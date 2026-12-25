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
	"math"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	task2 "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type CopySegmentTaskSuite struct {
	suite.Suite
}

type copySegmentClusterMock struct {
	session.Cluster
}

func TestCopySegmentTask(t *testing.T) {
	suite.Run(t, new(CopySegmentTaskSuite))
}

func (s *CopySegmentTaskSuite) TestCopySegmentTask_GettersAndSetters() {
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
		{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
	}

	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}

	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        100,
		CollectionId: 2,
		NodeId:       5,
		TaskVersion:  1,
		TaskSlot:     1,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		Reason:       "test reason",
		IdMappings:   idMappings,
		CreatedTs:    12345,
		CompleteTs:   54321,
	})

	// Test all getters
	s.Equal(int64(1001), task.GetTaskId())
	s.Equal(int64(100), task.GetJobId())
	s.Equal(int64(2), task.GetCollectionId())
	s.Equal(int64(5), task.GetNodeId())
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
	s.Equal("test reason", task.GetReason())
	s.Equal(idMappings, task.GetIdMappings())
	s.NotNil(task.GetTR())

	// Test task.Task interface methods
	s.Equal(int64(1001), task.GetTaskID())
	s.Equal(taskcommon.CopySegment, task.GetTaskType())
	s.Equal(taskcommon.FromCopySegmentState(datapb.CopySegmentTaskState_CopySegmentTaskPending), task.GetTaskState())
	s.Equal(int64(1), task.GetTaskSlot())
	s.Equal(int64(1), task.GetTaskVersion())
}

func (s *CopySegmentTaskSuite) TestCopySegmentTask_Clone() {
	original := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}

	original.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        100,
		CollectionId: 2,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		Reason:       "original reason",
	})

	// Clone the task
	cloned := original.Clone()

	// Verify cloned task has same values
	s.Equal(original.GetTaskId(), cloned.GetTaskId())
	s.Equal(original.GetJobId(), cloned.GetJobId())
	s.Equal(original.GetCollectionId(), cloned.GetCollectionId())
	s.Equal(original.GetState(), cloned.GetState())
	s.Equal(original.GetReason(), cloned.GetReason())

	// Verify time recorder is same reference
	s.Equal(original.GetTR(), cloned.GetTR())

	// Verify they share the same task pointer (not deep copy)
	clonedImpl := cloned.(*Task)
	s.Equal(original.Task.Load(), clonedImpl.Task.Load())
}

func (s *CopySegmentTaskSuite) TestWithCopyTaskJob() {
	task1 := &Task{
		Tr:    timerecord.NewTimeRecorder("task1"),
		Times: taskcommon.NewTimes(),
	}
	task1.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
		JobId:  100,
	})

	task2 := &Task{
		Tr:    timerecord.NewTimeRecorder("task2"),
		Times: taskcommon.NewTimes(),
	}
	task2.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1002,
		JobId:  200,
	})

	filter := WithCopyTaskJob(100)

	s.True(filter(task1))
	s.False(filter(task2))
}

func (s *CopySegmentTaskSuite) TestWithCopyTaskStates() {
	pendingTask := &Task{
		Tr:    timerecord.NewTimeRecorder("pending"),
		Times: taskcommon.NewTimes(),
	}
	pendingTask.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})

	inProgressTask := &Task{
		Tr:    timerecord.NewTimeRecorder("inprogress"),
		Times: taskcommon.NewTimes(),
	}
	inProgressTask.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1002,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	})

	completedTask := &Task{
		Tr:    timerecord.NewTimeRecorder("completed"),
		Times: taskcommon.NewTimes(),
	}
	completedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1003,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})

	// Test filter with single state
	filter1 := WithCopyTaskStates(datapb.CopySegmentTaskState_CopySegmentTaskPending)
	s.True(filter1(pendingTask))
	s.False(filter1(inProgressTask))
	s.False(filter1(completedTask))

	// Test filter with multiple states
	filter2 := WithCopyTaskStates(
		datapb.CopySegmentTaskState_CopySegmentTaskPending,
		datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	)
	s.True(filter2(pendingTask))
	s.True(filter2(inProgressTask))
	s.False(filter2(completedTask))
}

func (s *CopySegmentTaskSuite) TestUpdateCopyTaskState() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})

	// Apply update action
	action := UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress)
	action(task)

	// Verify state is updated
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
}

func (s *CopySegmentTaskSuite) TestUpdateCopyTaskReason() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
		Reason: "",
	})

	// Apply update action
	action := UpdateCopyTaskReason("task failed")
	action(task)

	// Verify reason is updated
	s.Equal("task failed", task.GetReason())
}

func (s *CopySegmentTaskSuite) TestUpdateCopyTaskNodeID() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
		NodeId: 0,
	})

	// Apply update action
	action := UpdateCopyTaskNodeID(5)
	action(task)

	// Verify node ID is updated
	s.Equal(int64(5), task.GetNodeId())
}

func (s *CopySegmentTaskSuite) TestUpdateCopyTaskCompleteTs() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:     1001,
		CompleteTs: 0,
	})

	now := uint64(time.Now().UnixNano())

	// Apply update action
	action := UpdateCopyTaskCompleteTs(now)
	action(task)

	// Verify complete timestamp is updated
	s.Equal(now, task.Task.Load().GetCompleteTs())
}

func (s *CopySegmentTaskSuite) TestMultipleUpdateActions() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:     1001,
		State:      datapb.CopySegmentTaskState_CopySegmentTaskPending,
		NodeId:     0,
		Reason:     "",
		CompleteTs: 0,
	})

	// Apply multiple update actions
	actions := []UpdateCopySegmentTaskAction{
		UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted),
		UpdateCopyTaskNodeID(5),
		UpdateCopyTaskReason("completed successfully"),
		UpdateCopyTaskCompleteTs(12345),
	}

	for _, action := range actions {
		action(task)
	}

	// Verify all updates are applied
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
	s.Equal(int64(5), task.GetNodeId())
	s.Equal("completed successfully", task.GetReason())
	s.Equal(uint64(12345), task.Task.Load().GetCompleteTs())
}

func (s *CopySegmentTaskSuite) TestWrapCopySegmentTaskLog() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        100,
		CollectionId: 2,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})

	// Test without extra fields
	fields := WrapCopySegmentTaskLog(task)
	s.Len(fields, 4)

	// Verify field names
	fieldNames := make(map[string]bool)
	for _, field := range fields {
		fieldNames[field.Key] = true
	}
	s.True(fieldNames["taskID"])
	s.True(fieldNames["jobID"])
	s.True(fieldNames["collectionID"])
	s.True(fieldNames["state"])

	// Test with extra fields
	extraFields := []mlog.Field{
		mlog.String("extra", "value"),
		mlog.Int64("number", 123),
	}
	fieldsWithExtra := WrapCopySegmentTaskLog(task, extraFields...)
	s.Len(fieldsWithExtra, 6)
}

func (s *CopySegmentTaskSuite) TestCombinedFilters() {
	tasks := []CopySegmentTask{
		&Task{
			Tr:    timerecord.NewTimeRecorder("task1"),
			Times: taskcommon.NewTimes(),
		},
		&Task{
			Tr:    timerecord.NewTimeRecorder("task2"),
			Times: taskcommon.NewTimes(),
		},
		&Task{
			Tr:    timerecord.NewTimeRecorder("task3"),
			Times: taskcommon.NewTimes(),
		},
		&Task{
			Tr:    timerecord.NewTimeRecorder("task4"),
			Times: taskcommon.NewTimes(),
		},
	}

	tasks[0].(*Task).Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
		JobId:  100,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	tasks[1].(*Task).Task.Store(&datapb.CopySegmentTask{
		TaskId: 1002,
		JobId:  100,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	})
	tasks[2].(*Task).Task.Store(&datapb.CopySegmentTask{
		TaskId: 1003,
		JobId:  200,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	tasks[3].(*Task).Task.Store(&datapb.CopySegmentTask{
		TaskId: 1004,
		JobId:  100,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})

	// Filter: jobID = 100 AND state = Pending or InProgress
	jobFilter := WithCopyTaskJob(100)
	stateFilter := WithCopyTaskStates(
		datapb.CopySegmentTaskState_CopySegmentTaskPending,
		datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	)

	var filtered []CopySegmentTask
	for _, task := range tasks {
		if jobFilter(task) && stateFilter(task) {
			filtered = append(filtered, task)
		}
	}

	// Should match tasks 1001 and 1002
	s.Len(filtered, 2)
	s.Equal(int64(1001), filtered[0].GetTaskId())
	s.Equal(int64(1002), filtered[1].GetTaskId())
}

func (s *CopySegmentTaskSuite) TestTaskTimeOperations() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
	})

	// Set and get task time
	now := time.Now()
	task.SetTaskTime(taskcommon.TimeStart, now)

	retrievedTime := task.GetTaskTime(taskcommon.TimeStart)
	s.True(retrievedTime.Equal(now))
}

func (s *CopySegmentTaskSuite) TestTaskWithEmptyIdMappings() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:     1001,
		IdMappings: nil,
	})

	// Should return nil, not panic
	mappings := task.GetIdMappings()
	s.Nil(mappings)
}

func (s *CopySegmentTaskSuite) TestStateConversion() {
	testCases := []struct {
		copySegmentState datapb.CopySegmentTaskState
		expectedState    taskcommon.State
	}{
		{datapb.CopySegmentTaskState_CopySegmentTaskPending, taskcommon.Init},
		{datapb.CopySegmentTaskState_CopySegmentTaskInProgress, taskcommon.InProgress},
		{datapb.CopySegmentTaskState_CopySegmentTaskCompleted, taskcommon.Finished},
		{datapb.CopySegmentTaskState_CopySegmentTaskFailed, taskcommon.Failed},
	}

	for _, tc := range testCases {
		task := &Task{
			Tr:    timerecord.NewTimeRecorder("test task"),
			Times: taskcommon.NewTimes(),
		}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId: 1001,
			State:  tc.copySegmentState,
		})

		s.Equal(tc.expectedState, task.GetTaskState(),
			"State conversion failed for %v", tc.copySegmentState)
	}
}

func (s *CopySegmentTaskSuite) TestTaskType() {
	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId: 1001,
	})

	s.Equal(taskcommon.CopySegment, task.GetTaskType())
}

func (s *CopySegmentTaskSuite) TestCreateTaskOnWorkerUsesJobExternalFlag() {
	tests := []struct {
		name     string
		external bool
	}{
		{name: "local restore", external: false},
		{name: "external restore", external: true},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			task := CreateTestCopyTask(100, 2001).(*Task)
			task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
			copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
			task.CopyMeta = copyMeta

			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.External = test.external
			s.NoError(copyMeta.AddJob(context.Background(), job))

			req := &datapb.CopySegmentRequest{TaskID: task.GetTaskId()}
			mockAssemble := mockey.Mock(AssembleCopySegmentRequest).Return(req, nil).Build()
			defer mockAssemble.UnPatch()

			charged := taskcommon.Resource{CPU: 3, Memory: 123 << 20}
			var placed taskcommon.Resource
			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().CreateCopySegment(int64(10), req, int64(100), test.external, mock.Anything).RunAndReturn(
				func(_ int64, _ *datapb.CopySegmentRequest, _ int64, _ bool, resource taskcommon.Resource) error {
					placed = resource
					return nil
				})

			task.CreateTaskOnWorker(10, cluster, charged)
			// The dispatch ships exactly what the scheduler placed the task on.
			s.Equal(charged, placed)

			updated := copyMeta.GetTask(context.Background(), task.GetTaskId())
			s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, updated.GetState())
			s.EqualValues(10, updated.GetNodeId())
			placement, present := updated.GetIndexWriteToManifest()
			s.True(present)
			s.Equal(index.WriteSegmentIndexToManifest(), placement)
		})
	}
}

func (s *CopySegmentTaskSuite) TestCreateTaskOnWorkerFailsUnsupportedExternalTask() {
	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
	task.CopyMeta = copyMeta

	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.External = true
	s.NoError(copyMeta.AddJob(context.Background(), job))

	req := &datapb.CopySegmentRequest{TaskID: task.GetTaskId()}
	assembleMock := mockey.Mock(AssembleCopySegmentRequest).Return(req, nil).Build()
	defer assembleMock.UnPatch()

	cluster := &copySegmentClusterMock{}
	createMock := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).
		Return(merr.Wrapf(merr.ErrServiceUnimplemented,
			"unrecognized task type '%s'", taskcommon.ExternalCopySegment)).Build()
	defer createMock.UnPatch()

	task.CreateTaskOnWorker(10, cluster, task.GetTaskResource())

	updatedTask := copyMeta.GetTask(context.Background(), task.GetTaskId())
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Contains(updatedTask.GetReason(), "datanode does not support the requested copy segment task")
	updatedJob := copyMeta.GetJob(context.Background(), task.GetJobId())
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	s.Equal(updatedTask.GetReason(), updatedJob.GetReason())
}

func (s *CopySegmentTaskSuite) TestCreateTaskOnWorkerRetriesOtherErrors() {
	tests := []struct {
		name            string
		external        bool
		writeToManifest bool
		err             error
	}{
		{
			name:     "external service not ready",
			external: true,
			err:      merr.WrapErrServiceNotReady("datanode", 10, "Initializing"),
		},
		{
			name:            "segment rooted service not ready",
			writeToManifest: true,
			err:             merr.ErrServiceNotReady,
		},
		{
			name:            "segment rooted local unimplemented",
			writeToManifest: true,
			err:             merr.Wrapf(merr.ErrServiceUnimplemented, "unsupported local task"),
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			task := CreateTestCopyTask(100, 2001).(*Task)
			task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
			UpdateCopyTaskIndexWriteToManifest(test.writeToManifest)(task)
			copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
			task.CopyMeta = copyMeta

			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.External = test.external
			s.NoError(copyMeta.AddJob(context.Background(), job))

			req := &datapb.CopySegmentRequest{TaskID: task.GetTaskId()}
			assembleMock := mockey.Mock(AssembleCopySegmentRequest).Return(req, nil).Build()
			defer assembleMock.UnPatch()

			cluster := &copySegmentClusterMock{}
			createMock := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).
				Return(test.err).Build()
			defer createMock.UnPatch()

			task.CreateTaskOnWorker(10, cluster, task.GetTaskResource())

			updatedTask := copyMeta.GetTask(context.Background(), task.GetTaskId())
			s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskPending, updatedTask.GetState())
			s.Empty(updatedTask.GetReason())
			updatedJob := copyMeta.GetJob(context.Background(), task.GetJobId())
			s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
		})
	}
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_NotCompletedKeepsTaskInProgress() {
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(
		&datapb.QueryCopySegmentResponse{
			TaskID: 1001,
			State:  datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		},
		nil,
	)

	task := &Task{
		Tr:    timerecord.NewTimeRecorder("test"),
		Times: taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        100,
		CollectionId: 100,
		NodeId:       10,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	})

	task.QueryTaskOnWorker(cluster)

	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_TransientRPCErrorKeepsInProgress() {
	// A transient transport error (network blip, RPC timeout, node briefly not
	// ready) must NOT fail the task or its parent job, and must NOT re-dispatch
	// it either: the worker-side task may still be running, and re-dispatching
	// would start a concurrent duplicate copy. The task stays InProgress on the
	// same node and is simply queried again on the next check round.
	transientErrs := []error{
		errors.New("rpc failed"),
		merr.WrapErrServiceNotReady("datanode", 10, "Initializing"),
	}
	for _, transientErr := range transientErrs {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(nil, transientErr)

		task := CreateTestCopyTask(100, 2001).(*Task)
		task.Task.Load().NodeId = 10
		copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
		// A parent job in Executing state must remain untouched by the retry.
		s.NoError(copyMeta.AddJob(context.Background(), NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

		task.QueryTaskOnWorker(cluster)

		updatedTask := copyMeta.GetTask(context.Background(), 1001)
		s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, updatedTask.GetState())
		s.EqualValues(10, updatedTask.GetNodeId())
		s.Empty(updatedTask.GetReason())
		// The parent job must NOT be failed - the task retries by polling.
		s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting,
			copyMeta.GetJob(context.Background(), 100).GetState())
	}
}

func (s *CopySegmentTaskSuite) TestScheduler_OneOffTransientErrorDoesNotRedispatch() {
	// Regression test at the global-scheduler level: a one-off transport error
	// while querying an InProgress copy-segment task must NOT trigger a second
	// CreateCopySegment dispatch. The task stays in runningTasks (InProgress on
	// the same node) and is simply queried again on the next check tick.
	cluster := session.NewMockCluster(s.T())
	var queries atomic.Int32
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).RunAndReturn(
		func(nodeID int64, req *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
			s.EqualValues(10, nodeID)
			if queries.Add(1) == 1 {
				return nil, errors.New("one-off transport error")
			}
			return &datapb.QueryCopySegmentResponse{
				TaskID: 1001,
				State:  datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			}, nil
		})
	var creates atomic.Int32
	cluster.EXPECT().CreateCopySegment(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(int64, *datapb.CopySegmentRequest, int64, bool, taskcommon.Resource) error {
			creates.Add(1)
			return nil
		}).Maybe()
	// Only reached if the task is wrongly reset to Pending and re-scheduled.
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		10: {NodeID: 10, AvailableSlots: 16},
	}).Maybe()

	copyTask := CreateTestCopyTask(100, 2001).(*Task)
	copyTask.Task.Load().NodeId = 10
	NewCopySegmentTaskTestMeta(s.T(), copyTask)

	scheduler := task2.NewGlobalTaskScheduler(context.Background(), cluster)
	scheduler.Enqueue(copyTask)
	scheduler.Start()
	defer scheduler.Stop()

	// The task must survive the transient error and keep being polled on the
	// same node across multiple check ticks.
	s.Eventually(func() bool { return queries.Load() >= 3 }, 10*time.Second, 20*time.Millisecond)
	s.EqualValues(0, creates.Load())
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, copyTask.GetState())
	s.EqualValues(10, copyTask.GetNodeId())
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_NodeGoneResetsToPending() {
	// Regression test for DataNode restart/replacement: the node manager
	// returns NodeNotFound, surfaced as a query error. The worker-side task is
	// confirmed lost, so the task must be reset to Pending with NullNodeID so
	// the scheduler re-dispatches it to a live node rather than polling the
	// dead node until the job-level timeout.
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(
		nil,
		merr.WrapErrNodeNotFound(10),
	)

	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().NodeId = 10
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
	s.NoError(copyMeta.AddJob(context.Background(), NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

	task.QueryTaskOnWorker(cluster)

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskPending, updatedTask.GetState())
	s.EqualValues(meta.NullNodeID, updatedTask.GetNodeId())
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting,
		copyMeta.GetJob(context.Background(), 100).GetState())
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_TaskNotFoundOnWorkerResetsToPending() {
	// Regression test for a DataNode that restarted but kept (or re-acquired)
	// its session: the node is reachable, but its in-memory task manager no
	// longer has the task, so QueryCopySegment surfaces the DataNode's
	// task-not-found status (importv2.WrapTaskNotFoundError -> ErrImportSysFailed)
	// as an error. The task is confirmed lost and must be reset to Pending with
	// NullNodeID for re-dispatch instead of polling until the job-level timeout.
	cluster := session.NewMockCluster(s.T())
	// Round-trip the error through Status -> Error exactly like
	// cluster.queryTask's merr.CheckRPCCall does with the DataNode's response
	// status, so the test also covers the code-preservation assumption.
	taskNotFoundErr := merr.Error(merr.Status(
		merr.WrapErrImportSysFailedMsg("cannot find import task with id %d", 1001)))
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(nil, taskNotFoundErr)

	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().NodeId = 10
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
	s.NoError(copyMeta.AddJob(context.Background(), NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

	task.QueryTaskOnWorker(cluster)

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskPending, updatedTask.GetState())
	s.EqualValues(meta.NullNodeID, updatedTask.GetNodeId())
	s.Empty(updatedTask.GetReason())
	// The parent job must NOT be failed - the task is re-dispatched.
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting,
		copyMeta.GetJob(context.Background(), 100).GetState())
}

func (s *CopySegmentTaskSuite) TestCreateTaskOnWorkerRedactsExternalAssembleError() {
	const (
		ak   = "copy-assemble-ak"
		sk   = "copy-assemble-sk"
		spec = `{"extfs":{"access_key_id":"copy-assemble-ak","access_key_value":"copy-assemble-sk"}}`
	)
	sink := mlog.CaptureGlobalLogs(s.T(), &mlog.Config{Level: "debug"})

	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
	copyMeta, mt := NewCopySegmentTaskTestMeta(s.T(), task)
	task.Meta = mt
	task.CopyMeta = copyMeta

	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.External = true
	job.ExternalSpec = spec
	s.Require().NoError(copyMeta.AddJob(context.Background(), job))

	assembleErr := merr.WrapErrIoPermissionDenied("s3://bucket/snap", errors.New("403 ak="+ak+" sk="+sk))
	assembleMock := mockey.Mock(loadCopySnapshotWithSegments).Return(nil, nil, nil, assembleErr).Build()
	defer assembleMock.UnPatch()

	task.CreateTaskOnWorker(10, &copySegmentClusterMock{}, task.GetTaskResource())

	updatedTask := copyMeta.GetTask(context.Background(), task.GetTaskId())
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	updatedJob := copyMeta.GetJob(context.Background(), task.GetJobId())
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	for _, surface := range []string{updatedTask.GetReason(), updatedJob.GetReason(), sink.String()} {
		s.NotContains(surface, ak)
		s.NotContains(surface, sk)
	}
	s.Contains(updatedJob.GetReason(), "<redacted>")
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_RedactsExternalWorkerFailureReason() {
	const (
		ak   = "worker-fail-ak"
		sk   = "worker-fail-sk"
		spec = `{"extfs":{"access_key_id":"worker-fail-ak","access_key_value":"worker-fail-sk"}}`
	)
	sink := mlog.CaptureGlobalLogs(s.T(), &mlog.Config{Level: "debug"})

	cluster := &copySegmentClusterMock{}
	defer mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(
		&datapb.QueryCopySegmentResponse{
			TaskID: 1001,
			State:  datapb.CopySegmentTaskState_CopySegmentTaskFailed,
			Reason: "copy failed: ak=" + ak + " sk=" + sk,
		},
		nil,
	).Build().UnPatch()

	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)
	task.CopyMeta = copyMeta
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.External = true
	job.ExternalSpec = spec
	s.Require().NoError(copyMeta.AddJob(context.Background(), job))

	task.QueryTaskOnWorker(cluster)

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	updatedJob := copyMeta.GetJob(context.Background(), 100)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	for _, surface := range []string{updatedTask.GetReason(), updatedJob.GetReason(), sink.String()} {
		s.NotContains(surface, ak)
		s.NotContains(surface, sk)
	}
	s.Contains(updatedJob.GetReason(), "<redacted>")
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_MarksFailedOnWorkerFailure() {
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(
		&datapb.QueryCopySegmentResponse{
			TaskID: 1001,
			State:  datapb.CopySegmentTaskState_CopySegmentTaskFailed,
			Reason: "worker failed",
		},
		nil,
	)

	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)

	task.QueryTaskOnWorker(cluster)

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Equal("worker failed", updatedTask.GetReason())
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_CompletedSyncsTask() {
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(
		&datapb.QueryCopySegmentResponse{
			TaskID: 1001,
			State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{
				{
					SegmentId:    2001,
					ImportedRows: 100,
					Binlogs:      MakeTestCopySegmentBinlogs(),
					ManifestPath: "manifest-path",
				},
			},
		},
		nil,
	)

	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := NewCopySegmentTaskTestMeta(s.T(), task)
	err := m.AddSegment(context.Background(), NewTestCopySegment(2001))
	s.NoError(err)

	task.QueryTaskOnWorker(cluster)

	segment := m.GetSegment(context.Background(), 2001)
	s.Equal(commonpb.SegmentState_Flushed, segment.GetState())
	s.Equal("manifest-path", segment.GetManifestPath())

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, updatedTask.GetState())
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_CompletedUpdatesSegment() {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()

	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := NewCopySegmentTaskTestMeta(s.T(), task)

	err := m.AddSegment(ctx, NewTestCopySegment(2001))
	s.NoError(err)

	insertBinlogs := MakeTestCopySegmentBinlogs()
	resp := &datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{
			{
				SegmentId:    2001,
				ImportedRows: 100,
				Binlogs:      insertBinlogs,
				ManifestPath: "manifest-path",
			},
		},
	}

	meta.DrainStatsBuildChForTest()
	defer meta.DrainStatsBuildChForTest()
	err = SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, nil)
	s.NoError(err)
	s.Equal([]UniqueID{2001}, meta.DrainStatsBuildChForTest(), "restored segments may still need stats the snapshot did not carry")

	segment := m.GetSegment(ctx, 2001)
	s.Equal(commonpb.SegmentState_Flushed, segment.GetState())
	s.Equal("manifest-path", segment.GetManifestPath())
	s.Equal(insertBinlogs, segment.GetBinlogs())

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, updatedTask.GetState())
	s.NotZero(updatedTask.(*Task).Task.Load().GetCompleteTs())

	// The restored segment is enqueued so indexes missing from the snapshot
	// get built.
	meta.AssertBuildIndexEvents(s.T(), 2001)
	meta.AssertNoBuildIndexEvent(s.T())

	// Replaying a finalized result must not republish or enqueue it again.
	s.NoError(SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, nil))
	meta.AssertNoBuildIndexEvent(s.T())
	s.Empty(meta.DrainStatsBuildChForTest(), "finalized replay must not enqueue stats again")
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_ReconcilesDataView() {
	setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, "false")
	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := NewCopySegmentTaskTestMeta(s.T(), task)
	s.Require().NoError(m.AddSegment(ctx, NewTestCopySegment(2001)))

	catalog := m.Catalog
	m.DataViewManager = dataview.NewManager(catalog, nil)

	resp := &datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{
			{SegmentId: 2001, ImportedRows: 100, Binlogs: MakeTestCopySegmentBinlogs()},
		},
	}

	// Copy completion no longer synchronously publishes the DataView; the
	// SegmentMeta mutation commits and the async recompute converges the
	// snapshot once restore collection publication clears IsImporting.
	err := SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, nil)
	s.NoError(err)
	s.True(m.GetSegment(ctx, 2001).GetIsImporting())
	s.Require().NoError(m.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(2001, false)))

	segments, err := m.LoadableProjection(ctx, 100, nil)
	s.NoError(err)
	_, err = m.DataViewManager.RecomputeNow(ctx, 100, func(_ context.Context, _ int64, _ *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
		return segments, nil
	})
	s.NoError(err)

	ref, err := m.DataViewManager.Latest(ctx, 100)
	s.NoError(err)
	s.Require().NotNil(ref)
	s.Equal([]int64{2001}, ref.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
	ref.Deref()
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_FailedResponseUpdatesTask() {
	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)

	err := SyncCopySegmentTask(context.TODO(), task, &datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		Reason: "worker failed",
	}, copyMeta, nil, nil)
	s.NoError(err)

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Equal("worker failed", updatedTask.GetReason())
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_DefaultStateNoop() {
	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, _ := NewCopySegmentTaskTestMeta(s.T(), task)

	err := SyncCopySegmentTask(context.TODO(), task, &datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	}, copyMeta, nil, nil)
	s.NoError(err)

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, updatedTask.GetState())
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_UpdateSegmentsInfoErrorMarksFailed() {
	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := NewCopySegmentTaskTestMeta(s.T(), task)
	err := m.AddSegment(ctx, NewTestCopySegment(2001))
	s.NoError(err)

	err = SyncCopySegmentTask(context.TODO(), task, &datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{
			{
				SegmentId: 2001,
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID: 100,
						Binlogs: []*datapb.Binlog{
							{LogID: 1, LogPath: "invalid-log-path"},
						},
					},
				},
			},
		},
	}, copyMeta, m, nil)
	s.Error(err)

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Contains(updatedTask.GetReason(), "fieldBinlog no need to store logpath")
}

// index.CreateTestIndexMeta creates an index.IndexMeta with pre-registered index definitions for testing.
// If catalog is nil, use the real catalog backed by an isolated memory KV.

func (s *CopySegmentTaskSuite) TestClone_DeepCopiesProto() {
	task := CreateTestCopyTask(100, 2001).(*Task)

	cloned := task.Clone()
	// Mutating the clone (as UpdateTask actions do) must not leak into the
	// original task; otherwise a failed catalog save during UpdateTask leaves
	// the in-memory cache already mutated while etcd keeps the old state.
	UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed)(cloned)
	UpdateCopyTaskReason("mutated on clone")(cloned)

	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
	s.Empty(task.GetReason())
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, cloned.GetState())
	s.Equal("mutated on clone", cloned.GetReason())
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_EmptyResult() {
	result := &datapb.CopySegmentResult{
		SegmentId:  100,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{},
	}
	task := CreateTestCopyTask(1, 100)
	err := syncVectorScalarIndexes(context.Background(), result, task, &meta.Meta{}, nil, nil, nil)
	s.NoError(err)
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_SingleIndex() {
	collectionID := int64(1)
	segmentID := int64(100)

	indexes := map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
	}
	im := index.CreateTestIndexMeta(s.T(), collectionID, indexes)
	copyStore := metacache.NewMetaStore(nil)
	m := &meta.Meta{IndexCatalog: im, Segments: meta.NewSegmentsInfo(copyStore), MetaStore: copyStore}
	m.Segments.SetSegment(segmentID, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           segmentID,
		CollectionID: collectionID,
		NumOfRows:    4321,
	}))

	result := &datapb.CopySegmentResult{
		SegmentId:    segmentID,
		ImportedRows: 0,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
			5001: {
				FieldId:        101,
				IndexId:        200, // source indexID
				BuildId:        5001,
				IndexName:      "vec_idx",
				IndexFilePaths: []string{"HNSW"},
				IndexSize:      10000,
			},
		},
	}
	task := CreateTestCopyTask(collectionID, segmentID)

	err := syncVectorScalarIndexes(context.Background(), result, task, m, testCopyIndexMeta(m), nil, nil)
	s.NoError(err)

	// Verify the segment index was added with target indexID and Finished state
	segIdx, ok := im.SegmentBuildInfo.Get(5001)
	s.True(ok)
	s.Equal(int64(300), segIdx.IndexID) // target indexID, not source 200
	s.Equal(commonpb.IndexState_Finished, segIdx.IndexState)
	s.Equal(int64(4321), segIdx.NumRows)
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_PreservesIndexStorePathVersion() {
	collectionID := int64(1)
	segmentID := int64(100)

	indexes := map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "idx_v0"},
		301: {CollectionID: collectionID, FieldID: 102, IndexID: 301, IndexName: "idx_v1"},
	}
	im := index.CreateTestIndexMeta(s.T(), collectionID, indexes)
	m := &meta.Meta{IndexCatalog: im}

	result := &datapb.CopySegmentResult{
		SegmentId:    segmentID,
		ImportedRows: 1000,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
			2001: {
				FieldId:               101,
				IndexId:               1001,
				BuildId:               2001,
				IndexName:             "idx_v0",
				IndexFilePaths:        []string{"v0_file"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
			},
			2002: {
				FieldId:               102,
				IndexId:               1002,
				BuildId:               2002,
				IndexName:             "idx_v1",
				IndexFilePaths:        []string{"v1_file"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
			},
		},
	}
	task := CreateTestCopyTask(collectionID, segmentID)

	err := syncVectorScalarIndexes(context.Background(), result, task, m, testCopyIndexMeta(m), nil, nil)
	s.NoError(err)

	segIdxV0, ok := im.SegmentBuildInfo.Get(2001)
	s.True(ok)
	s.Equal(indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED, segIdxV0.IndexStorePathVersion)

	segIdxV1, ok := im.SegmentBuildInfo.Get(2002)
	s.True(ok)
	s.Equal(indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED, segIdxV1.IndexStorePathVersion)
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_MultipleIndexesPerField() {
	collectionID := int64(1)
	segmentID := int64(100)

	// Two JSON path indexes on the same field (fieldID=101)
	indexes := map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "idx_category"},
		301: {CollectionID: collectionID, FieldID: 101, IndexID: 301, IndexName: "idx_price"},
		302: {CollectionID: collectionID, FieldID: 102, IndexID: 302, IndexName: "vec_idx"},
	}
	im := index.CreateTestIndexMeta(s.T(), collectionID, indexes)
	m := &meta.Meta{IndexCatalog: im}

	// Result keyed by buildID (not fieldID), with IndexName for matching
	result := &datapb.CopySegmentResult{
		SegmentId:    segmentID,
		ImportedRows: 1000,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
			5001: {
				FieldId:        101,
				IndexId:        200, // source indexID
				BuildId:        5001,
				IndexName:      "idx_category",
				IndexFilePaths: []string{"inverted1"},
				IndexSize:      3000,
			},
			5002: {
				FieldId:        101, // same field!
				IndexId:        201, // different source indexID
				BuildId:        5002,
				IndexName:      "idx_price",
				IndexFilePaths: []string{"inverted2"},
				IndexSize:      4000,
			},
			5003: {
				FieldId:        102,
				IndexId:        202,
				BuildId:        5003,
				IndexName:      "vec_idx",
				IndexFilePaths: []string{"HNSW"},
				IndexSize:      10000,
			},
		},
	}
	task := CreateTestCopyTask(collectionID, segmentID)

	err := syncVectorScalarIndexes(context.Background(), result, task, m, testCopyIndexMeta(m), nil, nil)
	s.NoError(err)

	// All three indexes should be synced with correct target indexIDs
	for buildID, expectedIndexID := range map[int64]int64{5001: 300, 5002: 301, 5003: 302} {
		segIdx, ok := im.SegmentBuildInfo.Get(buildID)
		s.True(ok, "buildID %d should exist", buildID)
		s.Equal(expectedIndexID, segIdx.IndexID, "buildID %d should map to indexID %d", buildID, expectedIndexID)
		s.Equal(commonpb.IndexState_Finished, segIdx.IndexState)
	}
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_IndexNameNotFound() {
	collectionID := int64(1)
	segmentID := int64(100)

	indexes := map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
	}
	im := index.CreateTestIndexMeta(s.T(), collectionID, indexes)
	m := &meta.Meta{IndexCatalog: im}

	// Source has an index name that doesn't exist in target -> should skip
	result := &datapb.CopySegmentResult{
		SegmentId:    segmentID,
		ImportedRows: 1000,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
			5001: {
				FieldId:   101,
				BuildId:   5001,
				IndexName: "nonexistent_idx",
			},
		},
	}
	task := CreateTestCopyTask(collectionID, segmentID)

	err := syncVectorScalarIndexes(context.Background(), result, task, m, testCopyIndexMeta(m), nil, nil)
	s.NoError(err)

	// Should not be added
	_, ok := im.SegmentBuildInfo.Get(5001)
	s.False(ok)
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_AddSegmentIndexError() {
	collectionID := int64(1)
	segmentID := int64(100)

	errCatalog := catalogmocks.NewGenericCatalog(s.T())
	errCatalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).
		Return(merr.ErrServiceUnavailable)

	indexes := map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
	}
	im := index.CreateTestIndexMeta(s.T(), collectionID, indexes, errCatalog)
	m := &meta.Meta{IndexCatalog: im}

	result := &datapb.CopySegmentResult{
		SegmentId:    segmentID,
		ImportedRows: 1000,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
			5001: {FieldId: 101, BuildId: 5001, IndexName: "vec_idx", IndexFilePaths: []string{"HNSW"}},
		},
	}
	task := CreateTestCopyTask(collectionID, segmentID)

	copyCatalog := catalogmocks.NewGenericCatalog(s.T())
	copyCatalog.EXPECT().List(mock.Anything, metastore.CopySegmentJobType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf(nil), nil)
	copyCatalog.EXPECT().List(mock.Anything, metastore.CopySegmentTaskType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf(nil), nil)
	copyCatalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.CopySegmentTaskType)).Return(nil).Maybe()
	copyCatalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.CopySegmentJobType)).Return(nil).Maybe()
	copyMeta, cmErr := NewCopySegmentMeta(context.TODO(), copyCatalog, nil, nil, nil, nil)
	s.NoError(cmErr)

	syncErr := syncVectorScalarIndexes(context.Background(), result, task, m, testCopyIndexMeta(m), copyMeta, nil)
	s.Error(syncErr)
	s.ErrorIs(syncErr, merr.ErrServiceUnavailable)
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_KeepsImportingFlagUntilJobPublish() {
	setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, "false")
	for _, tc := range []struct {
		name     string
		version  int64
		manifest string
	}{
		{"legacy", storage.StorageV1, ""},
		{"empty manifest", storage.StorageV3, ""},
		{"acknowledged manifest", storage.StorageV3, `{"ver":3,"base_path":"files/insert_log/1/10/100"}`},
	} {
		s.Run(tc.name, func() {
			// An explicit empty index acknowledgement publishes without storage I/O.
			reader := mockey.Mock(packed.GetManifestIndexInfosAsync).Return(nil, merr.ErrServiceUnavailable).Build()
			defer reader.UnPatch()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			ms := metacache.NewMetaStore(catalog)
			mt := &meta.Meta{Ctx: context.Background(), Catalog: catalog, Segments: meta.NewSegmentsInfo(ms), MetaStore: ms}
			mt.Segments.SetSegment(100, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 100, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
				State: commonpb.SegmentState_Importing, IsImporting: true, StorageVersion: tc.version,
			}))
			copyMeta, err := NewCopySegmentMeta(context.Background(), catalog, nil, testCopyIndexMeta(nil), nil, nil)
			s.Require().NoError(err)
			s.Require().NoError(copyMeta.AddJob(context.Background(), NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))
			result := &datapb.QueryCopySegmentResponse{
				State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
				SegmentResults: []*datapb.CopySegmentResult{{
					SegmentId: 100, ManifestPath: tc.manifest,
					Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
				}},
			}
			if tc.manifest != "" {
				result.SegmentResults[0].ManifestIndexRewritten = proto.Bool(true)
			}
			s.Require().NoError(SyncCopySegmentTask(context.TODO(), CreateTestCopyTask(1, 100), result, copyMeta, mt, testCopyIndexMeta(mt)))
			updated := mt.GetSegment(context.Background(), 100)
			s.Require().NotNil(updated)
			s.Equal(commonpb.SegmentState_Flushed, updated.GetState())
			s.True(updated.GetIsImporting())
			s.Equal(tc.manifest, updated.GetManifestPath())
			s.Zero(reader.Times())
		})
	}
}

// newCopiedManifestResultFixture wires a StorageV3 copy target plus a target
// index definition (indexID 300, "vec_idx") into the sync-path test meta, so a
// test can vary the worker acknowledgement and mocked manifest contents.
func (s *CopySegmentTaskSuite) newCopiedManifestResultFixture() (CopySegmentTask, CopySegmentMeta, *meta.Meta, *datapb.QueryCopySegmentResponse) {
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := NewCopySegmentTaskTestMeta(s.T(), task)
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath("files"))
	im := index.CreateTestIndexMeta(s.T(), 100, map[int64]*model.Index{
		300: {
			CollectionID: 100, FieldID: 101, IndexID: 300, IndexName: "vec_idx",
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
		},
	}, kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), ""))
	m.IndexCatalog = im
	task.indexMeta = im
	s.Require().NoError(m.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             2001,
		CollectionID:   100,
		PartitionID:    10,
		State:          commonpb.SegmentState_Importing,
		IsImporting:    true,
		InsertChannel:  "ch1",
		StorageVersion: storage.StorageV3,
	})))

	resp := &datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{
			SegmentId:              2001,
			Binlogs:                MakeTestCopySegmentBinlogs(),
			ManifestPath:           `{"ver":3,"base_path":"files/insert_log/100/10/2001"}`,
			ManifestIndexRewritten: proto.Bool(true),
			ManifestIndexBuildIds:  []int64{9001},
			IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{9001: {
				FieldId: 101, BuildId: 9001, IndexName: "vec_idx", IndexFilePaths: []string{"index.bin"},
			}},
		}},
	}
	return task, copyMeta, m, resp
}

func (s *CopySegmentTaskSuite) newCopiedManifestReadBackFixture() (CopySegmentTask, CopySegmentMeta, *meta.Meta, *index.IndexMeta, *datapb.QueryCopySegmentResponse) {
	task, copyMeta, m, resp := s.newCopiedManifestResultFixture()
	resp.SegmentResults[0].ManifestIndexRewritten = nil
	resp.SegmentResults[0].ManifestIndexBuildIds = nil
	return task, copyMeta, m, testCopyIndexMeta(m), resp
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_CleanManifestReadBackPublishes() {
	meta.MockManifestIndexSubmissions(s.T())
	ctx := context.Background()
	task, copyMeta, m, resp := s.newCopiedManifestResultFixture()
	resp.SegmentResults[0].ManifestIndexRewritten = nil

	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).Return([]packed.ManifestIndexInfo{
		copiedManifestReviewEntry(),
	}, nil).Build().UnPatch()

	err := SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, testCopyIndexMeta(m))
	s.Require().NoError(err)

	segment := m.GetSegment(ctx, 2001)
	s.Require().NotNil(segment)
	s.Equal(commonpb.SegmentState_Flushed, segment.GetState())
	s.Equal(resp.GetSegmentResults()[0].GetManifestPath(), segment.GetManifestPath())
	s.True(segment.GetManifestHasIndex(), "copy must publish the recovery marker with a manifest index entry")

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, updatedTask.GetState())
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_PlacementMismatchFailsBeforePublish() {
	meta.MockManifestIndexSubmissions(s.T())
	ctx := context.Background()
	task, copyMeta, m, resp := s.newCopiedManifestResultFixture()
	s.Require().NoError(copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskIndexWriteToManifest(true)))
	task = copyMeta.GetTask(ctx, task.GetTaskId())
	result := resp.GetSegmentResults()[0]
	result.ManifestIndexRewritten = proto.Bool(true)
	result.ManifestIndexBuildIds = nil
	result.IndexInfos = map[int64]*datapb.VectorScalarIndexInfo{
		9001: {
			FieldId:        101,
			BuildId:        9001,
			IndexName:      "vec_idx",
			IndexFilePaths: []string{"index.bin"},
		},
	}
	manifestReads := 0
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			manifestReads++
			return nil, merr.WrapErrIoFailedReason("must not be read")
		}).Build().UnPatch()

	err := SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, testCopyIndexMeta(m))
	s.Require().Error(err)
	s.Contains(err.Error(), "path version")
	s.Zero(manifestReads, "explicitly acknowledged empty indexes need no readback")

	segment := m.GetSegment(ctx, result.GetSegmentId())
	s.Require().NotNil(segment)
	s.Equal(commonpb.SegmentState_Importing, segment.GetState())
	s.True(segment.GetIsImporting())
	s.Empty(segment.GetManifestPath())
}

func bootIndexMetaForRestartNoBroker(t *testing.T, catalog metastore.GenericCatalog, collectionID int64) (*meta.Meta, *index.IndexTestMetas) {
	t.Helper()
	cm := meta.MetadataOnlyCopyManager{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test-restart"))}
	dm := &index.IndexTestMetas{}
	m, err := meta.NewMeta(context.TODO(), catalog, cm, meta.NewMetaStoreWithCollections(catalog, collectionID), nil, index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	return m, dm
}

// Snapshot restore installs index definitions first and then restores segment
// data through CopySegmentTask, so this is the copy/restore DataCoord-side
// placement matrix. The fake manifest store represents the exact pointer the
// DataNode returned; the real in-memory catalog proves where the corresponding
// SegmentIndex record was persisted.
func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_IndexWritePlacementMatrix() {
	const (
		collectionID = int64(100)
		partitionID  = int64(10)
		segmentID    = int64(2001)
		indexID      = int64(300)
		buildID      = int64(9001)
	)

	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "manifest writes disabled", enabled: false},
		{name: "manifest writes enabled", enabled: true},
	} {
		s.Run(tc.name, func() {
			// The runtime switch has flipped by the time the result is handled.
			// The task's persisted dispatch-time value must still win.
			meta.WithSegmentIndexManifestWrites(s.T(), !tc.enabled)
			store := meta.NewFakeManifestStore(s.T())
			ctx := context.Background()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			m, dm := bootIndexMetaForRestartNoBroker(s.T(), catalog, collectionID)
			s.Require().NoError(dm.IndexMeta.CreateIndex(ctx, &model.Index{
				CollectionID: collectionID,
				FieldID:      101,
				IndexID:      indexID,
				IndexName:    "vec_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
			}))
			s.Require().NoError(m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:             segmentID,
				CollectionID:   collectionID,
				PartitionID:    partitionID,
				State:          commonpb.SegmentState_Importing,
				IsImporting:    true,
				NumOfRows:      100,
				InsertChannel:  "ch1",
				StorageVersion: storage.StorageV3,
			})))

			task := CreateTestCopyTask(collectionID, segmentID).(*Task)
			task.Task.Load().IndexWriteToManifest = proto.Bool(tc.enabled)
			copyMeta, err := NewCopySegmentMeta(ctx, catalog, m, dm.IndexMeta, nil, nil)
			s.Require().NoError(err)
			s.Require().NoError(copyMeta.AddJob(ctx, NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting)))
			s.Require().NoError(copyMeta.AddTask(ctx, task))
			// Reload the task from etcd to cover a DataCoord restart between
			// dispatch and worker completion.
			copyMeta, err = NewCopySegmentMeta(ctx, catalog, m, dm.IndexMeta, nil, nil)
			s.Require().NoError(err)
			task = copyMeta.GetTask(ctx, task.GetTaskId()).(*Task)
			persistedPlacement, present := task.GetIndexWriteToManifest()
			s.True(present)
			s.Equal(tc.enabled, persistedPlacement)

			manifestPath := packed.MarshalManifestPath("/tmp/test-restart/files/insert_log/100/10/2001", 3)
			var manifestBuildIDs []int64
			if tc.enabled {
				store.Revisions[manifestPath] = []packed.ManifestIndexInfo{{
					ColumnName:            "vector",
					IndexName:             "vec_idx",
					IndexType:             "HNSW",
					Properties:            map[string]string{common.IndexTypeKey: "HNSW"},
					Path:                  "/tmp/test-restart/index_files/9001/0/10/2001",
					FieldID:               101,
					IndexID:               indexID,
					BuildID:               buildID,
					NumRows:               100,
					SerializedSize:        1024,
					MemSize:               1024,
					IndexFileKeys:         []string{"index.bin"},
					IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
				}}
				manifestBuildIDs = []int64{buildID}
			}
			resp := &datapb.QueryCopySegmentResponse{
				TaskID: task.GetTaskId(),
				State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
				SegmentResults: []*datapb.CopySegmentResult{{
					SegmentId:              segmentID,
					ImportedRows:           100,
					Binlogs:                MakeTestCopySegmentBinlogs(),
					ManifestPath:           manifestPath,
					ManifestIndexRewritten: proto.Bool(true),
					ManifestIndexBuildIds:  manifestBuildIDs,
					IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
						buildID: {
							FieldId:        101,
							BuildId:        buildID,
							IndexName:      "vec_idx",
							IndexFilePaths: []string{"index.bin"},
							IndexSize:      1024,
						},
					},
				}},
			}

			s.Require().NoError(SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, dm.IndexMeta))
			if tc.enabled {
				s.Greater(store.ReadCount, 0, "nonempty manifest indexes must be read back")
			} else {
				s.Zero(store.ReadCount, "explicitly acknowledged empty indexes need no readback")
			}

			io := packed.NewManifestIOContext(1)
			manifestEntries, err := packed.GetManifestIndexInfosAsync(ctx, io, manifestPath, nil)
			io.Close()
			s.Require().NoError(err)
			persisted, err := metastore.ListSegmentIndexes(ctx, catalog, collectionID)
			s.Require().NoError(err)
			if tc.enabled {
				s.Require().Len(manifestEntries, 1)
				s.EqualValues(buildID, manifestEntries[0].BuildID)
				s.Empty(persisted, "manifest-resident copied index must not remain in etcd")
			} else {
				s.Empty(manifestEntries, "disabled switch must leave the copied target manifest index-free")
				s.Require().Len(persisted, 1)
				s.EqualValues(buildID, persisted[0].BuildID)
				s.Equal(commonpb.IndexState_Finished, persisted[0].IndexState)
			}

			_, restartedDM := bootIndexMetaForRestartNoBroker(s.T(), catalog, collectionID)
			recovered := restartedDM.IndexMeta.GetSegmentIndexSummaries(collectionID, segmentID)
			s.Require().Len(recovered, 1)
			s.EqualValues(buildID, recovered[indexID].BuildID)
			s.Equal(commonpb.IndexState_Finished, recovered[indexID].IndexState)
		})
	}
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_LegacyStorageRetainsEtcdIndexes() {
	meta.MockManifestIndexSubmissions(s.T())
	for _, version := range []int64{storage.StorageV1, storage.StorageV2} {
		for _, enabled := range []bool{false, true} {
			s.Run(strconv.FormatInt(version, 10)+"/manifest="+strconv.FormatBool(enabled), func() {
				ctx := context.Background()
				// Result handling must follow persisted placement even after a switch flip.
				meta.WithSegmentIndexManifestWrites(s.T(), !enabled)
				catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
				m, dm := bootIndexMetaForRestartNoBroker(s.T(), catalog, 100)
				s.Require().NoError(dm.IndexMeta.CreateIndex(ctx, &model.Index{
					CollectionID: 100, FieldID: 101, IndexID: 300, IndexName: "vec_idx",
					IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				}))
				segment := NewTestCopySegment(2001)
				segment.StorageVersion = version
				segment.IsImporting = true
				s.Require().NoError(m.AddSegment(ctx, segment))
				task := CreateTestCopyTask(100, 2001).(*Task)
				task.Task.Load().IndexWriteToManifest = proto.Bool(enabled)
				copies, err := NewCopySegmentMeta(ctx, catalog, m, dm.IndexMeta, nil, nil)
				s.Require().NoError(err)
				s.Require().NoError(copies.AddJob(ctx, NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting)))
				s.Require().NoError(copies.AddTask(ctx, task))
				copies, err = NewCopySegmentMeta(ctx, catalog, m, dm.IndexMeta, nil, nil)
				s.Require().NoError(err)
				task = copies.GetTask(ctx, task.GetTaskId()).(*Task)
				reader := mockey.Mock(packed.GetManifestIndexInfosAsync).Return(nil, merr.ErrServiceUnavailable).Build()
				defer reader.UnPatch()
				s.Require().NoError(SyncCopySegmentTask(context.TODO(), task, &datapb.QueryCopySegmentResponse{
					State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
					SegmentResults: []*datapb.CopySegmentResult{{
						SegmentId: 2001, ImportedRows: 100, Binlogs: MakeTestCopySegmentBinlogs(),
						IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{9001: {
							BuildId: 9001, FieldId: 101, IndexName: "vec_idx", IndexFilePaths: []string{"index.bin"},
						}},
					}},
				}, copies, m, dm.IndexMeta))
				s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
				s.Equal(commonpb.SegmentState_Flushed, m.GetSegment(ctx, 2001).GetState())
				s.True(m.GetSegment(ctx, 2001).GetIsImporting())
				persisted, err := metastore.ListSegmentIndexes(ctx, catalog, 100)
				s.Require().NoError(err)
				s.Require().Len(persisted, 1)
				s.EqualValues(9001, persisted[0].BuildID)
				s.Equal([]string{"index.bin"}, persisted[0].IndexFileKeys)
				_, restartedDM := bootIndexMetaForRestartNoBroker(s.T(), catalog, 100)
				indexes := restartedDM.IndexMeta.GetSegmentIndexSummaries(100, 2001)
				s.Require().Len(indexes, 1)
				s.EqualValues(9001, indexes[300].BuildID)
				s.Equal(commonpb.IndexState_Finished, indexes[300].IndexState)
			})
		}
	}
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_PreservesImportingFlagOnFailure() {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()
	meta.DrainStatsBuildChForTest()
	defer meta.DrainStatsBuildChForTest()

	collectionID := int64(1)
	segmentID := int64(103)

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	ms5 := metacache.NewMetaStore(catalog)
	mt := &meta.Meta{Ctx: context.Background(), Catalog: catalog, Segments: meta.NewSegmentsInfo(ms5), MetaStore: ms5}
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            segmentID,
		CollectionID:  collectionID,
		PartitionID:   10,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Importing,
		IsImporting:   true,
	}))
	copyMeta, err := NewCopySegmentMeta(context.Background(), catalog, nil, nil, nil, nil)
	s.Require().NoError(err)
	s.Require().NoError(copyMeta.AddJob(context.Background(), NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

	failSegmentWrite := mockey.Mock((*kvdatacoord.Catalog).Update).When(
		func(_ *kvdatacoord.Catalog, _ context.Context, actions ...metastore.UpdateAction) bool {
			for _, action := range actions {
				if _, ok := action.Entry.(*datapb.SegmentInfo); ok {
					return true
				}
			}
			return false
		},
	).Return(errors.New("alter failed")).Build()
	defer failSegmentWrite.UnPatch()

	result := &datapb.QueryCopySegmentResponse{
		State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{
			SegmentId: segmentID,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: 4, LogPath: "files/binlog/4"}},
			}},
		}},
	}
	task := CreateTestCopyTask(collectionID, segmentID)

	err = SyncCopySegmentTask(context.TODO(), task, result, copyMeta, mt, nil)
	s.Require().Error(err)
	updated := mt.GetSegment(context.Background(), segmentID)
	s.Require().NotNil(updated)
	s.Equal(commonpb.SegmentState_Importing, updated.GetState())
	s.True(updated.GetIsImporting())
	meta.AssertNoBuildIndexEvent(s.T())
	s.Empty(meta.DrainStatsBuildChForTest(), "failed finalization must not enqueue stats")
}

func TestAssembleCopySegmentRequest_MarksExternalCollection(t *testing.T) {
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			CollectionId: 100,
			Name:         "test_snapshot",
		},
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "external_pk", ExternalField: "pk"},
				},
			},
		},
		Segments: []*datapb.SegmentDescription{
			{
				SegmentId:   1,
				PartitionId: 10,
				IndexFiles: []*indexpb.IndexFilePathInfo{{
					IndexFilePaths: []string{
						"source-root/files/files/index_files/1001/2001/3001/index",
					},
				}},
			},
		},
	}

	sm := &snapshotReadTarget{}
	mockReadSnapshot := mockey.Mock((*snapshotReadTarget).ReadSnapshotData).Return(snapshotData, nil).Build()
	defer mockReadSnapshot.UnPatch()

	mockStorageConfig := mockey.Mock(meta.CreateStorageConfig).Return(nil).Build()
	defer mockStorageConfig.UnPatch()

	task := CreateTestCopyTask(100, 2001).(*Task)
	task.SnapshotMeta = sm
	task.Alloc = &EmbeddedAllocator{}
	mockAlloc := mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (typeutil.UniqueID, error) { return 9001, nil }).Build()
	defer mockAlloc.UnPatch()
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:        100,
			CollectionId: 100,
			SnapshotName: "test_snapshot",
		},
		Tr:            timerecord.NewTimeRecorder("test_job"),
		SnapshotCache: &CopySegmentSnapshotCache{},
	}

	req, err := AssembleCopySegmentRequest(task, job)
	assert.NoError(t, err)
	assert.Len(t, req.GetSources(), 1)
	assert.True(t, req.GetSources()[0].GetIsExternalCollection())
}

func TestAssembleCopySegmentRequest_RecomputeStatsFlag(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "recompute_flag_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true},
		},
	}

	runAssemble := func(t *testing.T, seg *datapb.SegmentDescription) *datapb.CopySegmentRequest {
		t.Helper()
		snapshotData := &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100, Name: "snap"},
			Collection:   &datapb.CollectionDescription{Schema: schema},
			Segments:     []*datapb.SegmentDescription{seg},
		}
		sm := &snapshotReadTarget{}
		defer mockey.Mock((*snapshotReadTarget).ReadSnapshotData).Return(snapshotData, nil).Build().UnPatch()
		defer mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{}).Build().UnPatch()

		task := CreateTestCopyTask(100, 2001).(*Task)
		task.SnapshotMeta = sm
		task.Alloc = &EmbeddedAllocator{}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{JobId: 100, CollectionId: 100, SnapshotName: "snap"},
			Tr:             timerecord.NewTimeRecorder("test_job"),
			SnapshotCache:  &CopySegmentSnapshotCache{},
		}
		req, err := AssembleCopySegmentRequest(task, job)
		require.NoError(t, err)
		require.Len(t, req.GetSources(), 1)
		return req
	}

	// New snapshot carrying authoritative Stats: RecomputeStats stays false and Schema is omitted.
	reqNew := runAssemble(t, &datapb.SegmentDescription{
		SegmentId: 1, PartitionId: 10, StorageVersion: storage.StorageV3,
		SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
		ManifestPath:     packed.MarshalManifestPath("files/insert_log/100/10/1", 2),
		ManifestHasIndex: proto.Bool(false),
		Stats:            &datapb.Statistics{InsertBinlogSize: 4096},
	})
	assert.False(t, reqNew.GetSources()[0].GetRecomputeStats())
	assert.Nil(t, reqNew.GetSchema())

	// Legacy pre-Stats V3 snapshot: sets RecomputeStats=true and attaches collection Schema.
	reqLegacy := runAssemble(t, &datapb.SegmentDescription{
		SegmentId: 1, PartitionId: 10, StorageVersion: storage.StorageV3,
		SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
		ManifestPath:     packed.MarshalManifestPath("files/insert_log/100/10/1", 2),
		ManifestHasIndex: proto.Bool(false),
	})
	assert.True(t, reqLegacy.GetSources()[0].GetRecomputeStats())
	assert.True(t, proto.Equal(schema, reqLegacy.GetSchema()))

	// Partial delete-only Stats on non-L0 V3 segment (InsertBinlogSize == 0): also sets RecomputeStats=true.
	reqDeleteOnly := runAssemble(t, &datapb.SegmentDescription{
		SegmentId: 1, PartitionId: 10, StorageVersion: storage.StorageV3,
		SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
		ManifestPath:     packed.MarshalManifestPath("files/insert_log/100/10/1", 2),
		ManifestHasIndex: proto.Bool(false),
		Stats:            &datapb.Statistics{DeleteNumRows: 50, DeltaBinlogSize: 1024, DeltaBinlogCount: 1},
	})
	assert.True(t, reqDeleteOnly.GetSources()[0].GetRecomputeStats())
	assert.True(t, proto.Equal(schema, reqDeleteOnly.GetSchema()))

	// V3 L0 segment carrying delete stats does NOT need recompute.
	reqL0WithStats := runAssemble(t, &datapb.SegmentDescription{
		SegmentId: 1, PartitionId: -1, StorageVersion: storage.StorageV3,
		SegmentLevel: datapb.SegmentLevel_L0, NumOfRows: 0,
		ManifestPath:     packed.MarshalManifestPath("files/insert_log/100/-1/1", 2),
		ManifestHasIndex: proto.Bool(false),
		Stats:            &datapb.Statistics{DeleteNumRows: 50, DeltaBinlogSize: 1024, DeltaBinlogCount: 1},
	})
	assert.False(t, reqL0WithStats.GetSources()[0].GetRecomputeStats())
	assert.Nil(t, reqL0WithStats.GetSchema())
}

func TestAssembleCopySegmentRequest_RecomputePluginContext(t *testing.T) {
	t.Cleanup(hookutil.SetTestCipher(nil))
	hookutil.InitTestCipher()
	for _, tc := range []struct {
		name           string
		omitSource     bool
		targetEZ       string
		stats          *datapb.Statistics
		wantSchemaName string
		wantEZ         int64
		wantErr        error
	}{
		{name: "source EZ", wantSchemaName: "source", wantEZ: 17},
		{name: "target EZ takes precedence while keeping source schema", targetEZ: "23", wantSchemaName: "source", wantEZ: 23},
		{name: "target schema fallback when source schema absent", omitSource: true, targetEZ: "23", wantSchemaName: "target", wantEZ: 23},
		{name: "authoritative stats", stats: &datapb.Statistics{InsertBinlogSize: 100}},
		{name: "invalid target EZ", targetEZ: "invalid", wantErr: merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, job := newAvroAssembleFixture(context.Background(), 1)
			snapshot := job.SnapshotCache.data
			if tc.omitSource {
				snapshot.Collection = nil
			} else {
				snapshot.Collection = &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{
					Name:       "source",
					Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}},
				}}
			}
			snapshot.Segments[0].ManifestHasIndex = proto.Bool(false)
			snapshot.Segments[0].Stats = tc.stats
			mt, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			target := &schemapb.CollectionSchema{Name: "target"}
			if tc.targetEZ != "" {
				target.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: tc.targetEZ}}
			}
			mt.AddCollection(&meta.CollectionInfo{ID: job.GetCollectionId(), Schema: target})
			task.Meta = mt
			req, err := AssembleCopySegmentRequest(task, job)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, req)
				return
			}
			require.NoError(t, err)
			if tc.wantEZ == 0 {
				require.Empty(t, req.GetPluginContext())
				return
			}
			require.Equal(t, tc.wantSchemaName, req.GetSchema().GetName())
			pluginContext, err := hookutil.GetCPluginContext(req.GetPluginContext(), job.GetCollectionId())
			require.NoError(t, err)
			require.Equal(t, tc.wantEZ, pluginContext.GetEncryptionZoneId())
			require.NotEmpty(t, pluginContext.GetEncryptionKey())
		})
	}
}

func TestDeriveSnapshotSourceRootURI_ByLayout(t *testing.T) {
	tests := []struct {
		name     string
		location string
		layout   datapb.SnapshotLayout
		want     string
	}{
		{
			name:     "self-contained uses bundle files root",
			location: "s3://bucket/source-root/snapshots/100/metadata/1.json",
			layout:   datapb.SnapshotLayout_SnapshotLayoutSelfContained,
			want:     "s3://bucket/source-root/files",
		},
		{
			name:     "referenced uses snapshot source root",
			location: "s3://bucket/source-root/snapshots/100/metadata/1.json",
			layout:   datapb.SnapshotLayout_SnapshotLayoutReferenced,
			want:     "s3://bucket/source-root",
		},
		{
			name:     "unknown legacy layout behaves as referenced",
			location: "s3://bucket/source-root/snapshots/100/metadata/1.json",
			layout:   datapb.SnapshotLayout_SnapshotLayoutUnknown,
			want:     "s3://bucket/source-root",
		},
		{
			name:     "endpoint style keeps bucket in path",
			location: "https://storage.example.com/bucket/source-root/snapshots/100/metadata/1.json",
			layout:   datapb.SnapshotLayout_SnapshotLayoutReferenced,
			want:     "https://storage.example.com/bucket/source-root",
		},
		{
			name:     "self-contained bucket root uses files root",
			location: "s3://bucket/snapshots/100/metadata/1.json",
			layout:   datapb.SnapshotLayout_SnapshotLayoutSelfContained,
			want:     "s3://bucket/files",
		},
		{
			name:     "referenced bucket root uses bucket root",
			location: "s3://bucket/snapshots/100/metadata/1.json",
			layout:   datapb.SnapshotLayout_SnapshotLayoutReferenced,
			want:     "s3://bucket",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := deriveSnapshotSourceRootURI(tt.location, tt.layout)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestAssembleCopySegmentRequest_ExternalSnapshotCarriesForeignSpecAndRef(t *testing.T) {
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:           1,
			CollectionId: 100,
			Name:         "test_snapshot",
		},
		Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
		Segments: []*datapb.SegmentDescription{
			{
				SegmentId:   1,
				PartitionId: 10,
				IndexFiles: []*indexpb.IndexFilePathInfo{{
					IndexFilePaths: []string{
						"source-root/files/files/index_files/1001/2001/3001/index",
					},
				}},
			},
		},
	}

	sm := &snapshotReadTarget{}
	sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(
			_ context.Context,
			_ *objectstorage.Config,
			direction snapshotstorage.Direction,
			foreignURI string,
			externalSpec string,
		) (*snapshotstorage.ResolvedForeignStorage, error) {
			assert.Equal(t, snapshotstorage.DirectionRestore, direction)
			assert.Equal(t, "s3://bucket/source-root/snapshots/100/metadata/1.json", foreignURI)
			assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, externalSpec)
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignBucket: "bucket",
				ForeignCM:     sourceCM,
			}, nil
		}).Build()
	defer mockResolve.UnPatch()
	mockReadExternal := mockey.Mock((*snapshotReadTarget).ReadExternalSnapshotDataWithChunkManager).To(
		func(_ *snapshotReadTarget, _ context.Context, gotCM storage.ChunkManager, snapshotS3Location string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
			assert.Same(t, sourceCM, gotCM)
			assert.Equal(t, "s3://bucket/source-root/snapshots/100/metadata/1.json", snapshotS3Location)
			assert.True(t, includeSegments)
			return snapshotData, nil
		}).Build()
	defer mockReadExternal.UnPatch()
	mockStorage := mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{RootPath: "target-root"}).Build()
	defer mockStorage.UnPatch()

	nextID := int64(9001)
	alloc := &EmbeddedAllocator{}
	mockAlloc := mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (typeutil.UniqueID, error) {
		id := nextID
		nextID++
		return id, nil
	}).Build()
	defer mockAlloc.UnPatch()

	task := &Task{
		Ctx:          context.Background(),
		SnapshotMeta: sm,
		Alloc:        alloc,
		Tr:           timerecord.NewTimeRecorder("test"),
		Times:        taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		TaskSlot:     16,
		JobId:        100,
		CollectionId: 200,
		IdMappings: []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: 2001, PartitionId: 20},
		},
	})

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              100,
			CollectionId:       200,
			SnapshotName:       "test_snapshot",
			External:           true,
			SnapshotS3Location: "s3://bucket/source-root/snapshots/100/metadata/1.json",
			ExternalSpec:       `{"extfs":{"region":"us-west-2"}}`,
		},
		Tr:            timerecord.NewTimeRecorder("test_job"),
		SnapshotCache: &CopySegmentSnapshotCache{},
	}

	req, err := AssembleCopySegmentRequest(task, job)

	require.NoError(t, err)
	require.NotNil(t, req)
	assert.EqualValues(t, 16, req.GetTaskSlot())
	assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, req.GetExternalSpec())
	require.Len(t, req.GetSources(), 1)
	assert.Equal(t, "s3://bucket/source-root/files", req.GetSources()[0].GetSourceRootPath())
}

func TestAssembleCopySegmentRequest_ExternalSnapshotFingerprint(t *testing.T) {
	const snapshotLocation = "s3://bucket/source-root/snapshots/100/metadata/1.json"
	newSnapshot := func() *snapshotstorage.SnapshotData {
		return &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{
				Id:           1,
				CollectionId: 100,
				Name:         "test_snapshot",
				S3Location:   snapshotLocation,
			},
			Collection: &datapb.CollectionDescription{},
			Layout:     datapb.SnapshotLayout_SnapshotLayoutReferenced,
			Segments: []*datapb.SegmentDescription{{
				SegmentId:   1,
				PartitionId: 10,
			}},
		}
	}
	newTask := func(sm *snapshotReadTarget) *Task {
		task := &Task{
			Ctx:          context.Background(),
			SnapshotMeta: sm,
			Tr:           timerecord.NewTimeRecorder("test"),
			Times:        taskcommon.NewTimes(),
		}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId:       1001,
			JobId:        100,
			CollectionId: 200,
			IdMappings: []*datapb.CopySegmentIDMapping{{
				SourceSegmentId: 1,
				TargetSegmentId: 2001,
				PartitionId:     20,
			}},
		})
		return task
	}

	t.Run("recovered snapshot mismatch is rejected", func(t *testing.T) {
		snapshotData := newSnapshot()
		sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
			ForeignBucket: "bucket",
			ForeignCM:     sourceCM,
		}, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*snapshotReadTarget).ReadExternalSnapshotDataWithChunkManager).
			Return(snapshotData, nil).Build()
		defer mockRead.UnPatch()

		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:               100,
				CollectionId:        200,
				SnapshotName:        "test_snapshot",
				External:            true,
				SnapshotS3Location:  snapshotLocation,
				SnapshotFingerprint: "different-fingerprint",
			},
			SnapshotCache: &CopySegmentSnapshotCache{},
		}

		req, err := AssembleCopySegmentRequest(newTask(&snapshotReadTarget{}), job)

		require.Error(t, err)
		assert.Nil(t, req)
		assert.True(t, errors.Is(err, merr.ErrDataIntegrity))
	})

	t.Run("matching snapshot is cached per job", func(t *testing.T) {
		snapshotData := newSnapshot()
		fingerprint, err := snapshotstorage.SnapshotFingerprint(snapshotData)
		require.NoError(t, err)
		sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
			ForeignBucket: "bucket",
			ForeignCM:     sourceCM,
		}, nil).Build()
		defer mockResolve.UnPatch()
		readCalls := 0
		mockRead := mockey.Mock((*snapshotReadTarget).ReadExternalSnapshotDataWithChunkManager).To(
			func(*snapshotReadTarget, context.Context, storage.ChunkManager, string, bool) (*snapshotstorage.SnapshotData, error) {
				readCalls++
				return snapshotData, nil
			}).Build()
		defer mockRead.UnPatch()
		mockStorage := mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{RootPath: "target-root"}).Build()
		defer mockStorage.UnPatch()

		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:               100,
				CollectionId:        200,
				SnapshotName:        "test_snapshot",
				External:            true,
				SnapshotS3Location:  snapshotLocation,
				SnapshotFingerprint: fingerprint,
			},
			SnapshotCache: &CopySegmentSnapshotCache{},
		}
		task := newTask(&snapshotReadTarget{})

		first, err := AssembleCopySegmentRequest(task, job)
		require.NoError(t, err)
		second, err := AssembleCopySegmentRequest(task, job)
		require.NoError(t, err)
		assert.Equal(t, first, second)
		assert.Equal(t, 1, readCalls)
	})
}

func TestAssembleCopySegmentRequest_AllocatesTextAndJsonBuildIDs(t *testing.T) {
	task, job := newAvroAssembleFixture(context.Background(), 1)
	segment := job.SnapshotCache.data.Segments[0]
	segment.IndexFiles = []*indexpb.IndexFilePathInfo{{BuildID: 3001, FieldID: 100, IndexID: 1001}}
	segment.TextIndexFiles = map[int64]*datapb.TextIndexStats{200: {FieldID: 200, BuildID: 4001}}
	segment.JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{300: {FieldID: 300, BuildID: 5001}}
	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()
	next := int64(9001)
	defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) {
		id := next
		next++
		return id, nil
	}).Build().UnPatch()
	// Re-dispatch must not reference artifacts from the previous attempt.
	seen := map[int64]bool{}
	for attempt := 0; attempt < 2; attempt++ {
		req, err := AssembleCopySegmentRequest(task, job)
		require.NoError(t, err)
		require.Len(t, req.Targets, 1)
		ids := req.Targets[0].GetNewBuildIds()
		require.Len(t, ids, 3)
		for _, sourceID := range []int64{3001, 4001, 5001} {
			id, ok := ids[sourceID]
			require.True(t, ok)
			require.GreaterOrEqual(t, id, int64(9001))
			require.False(t, seen[id], "build IDs must be unique across kinds and dispatch attempts")
			seen[id] = true
		}
	}
}

// EmbeddedAllocator: named type for mockey interface-method patching; avoids a
// go1.26 `go vet` printf-pass panic on method expressions of anonymous structs.

// assembleIndexPrecedenceFixture builds a one-segment copy request whose source
// is a StorageV3 segment carrying the snapshot's own (etcd-derived) index
// metadata, so a test only has to say what its manifest reports.
func assembleIndexPrecedenceFixture(t *testing.T,
	mutateSegment ...func(*datapb.SegmentDescription),
) (*datapb.CopySegmentRequest, int) {
	meta.MockManifestIndexSubmissions(t)
	t.Helper()

	task, job := newAvroAssembleFixture(context.Background(), 1)
	segment := job.SnapshotCache.data.Segments[0]
	segment.ManifestHasIndex = nil
	segment.IndexFiles = []*indexpb.IndexFilePathInfo{{BuildID: 3001, FieldID: 100, IndexID: 1001, IndexName: "vec_idx"}}
	for _, mutate := range mutateSegment {
		mutate(segment)
	}
	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()
	manifestReads := 0
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			manifestReads++
			return nil, nil
		}).Build().UnPatch()

	nextID := int64(9001)
	defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (typeutil.UniqueID, error) {
		id := nextID
		nextID++
		return id, nil
	}).Build().UnPatch()

	req, err := AssembleCopySegmentRequest(task, job)
	require.NoError(t, err)
	require.Len(t, req.GetSources(), 1)
	require.Len(t, req.GetTargets(), 1)
	return req, manifestReads
}

// A manifest written before index publication existed carries no index section.
// The segment still has indexes, recorded in etcd and captured by the snapshot,
// so the manifest must not be treated as the authority on whether they exist.

// Snapshot-captured index metadata is already complete, so DataCoord does not
// need to read the source manifest. DataNode handles inherited-entry retraction
// against the copied target manifest.
func TestAssembleCopySegmentRequest_SnapshotIndexFilesSkipManifestRead(t *testing.T) {
	req, manifestReads := assembleIndexPrecedenceFixture(t)

	// The snapshot answered which files to copy, so the manifest did not add to
	// or replace that list.
	indexFiles := req.GetSources()[0].GetIndexFiles()
	require.Len(t, indexFiles, 1)
	assert.Equal(t, int64(3001), indexFiles[0].GetBuildID())
	assert.Equal(t, "vec_idx", indexFiles[0].GetIndexName())
	assert.Zero(t, manifestReads)
}

func TestAssembleCopySegmentRequest_ManifestHasIndexFalseSkipsRead(t *testing.T) {
	req, manifestReads := assembleIndexPrecedenceFixture(t,
		func(segment *datapb.SegmentDescription) {
			segment.IndexFiles = nil
			segment.ManifestHasIndex = proto.Bool(false)
		})

	require.Len(t, req.GetSources(), 1)
	assert.NotNil(t, req.GetSources()[0].ManifestHasIndex)
	assert.False(t, req.GetSources()[0].GetManifestHasIndex())
	assert.Empty(t, req.GetSources()[0].GetIndexFiles())
	assert.Zero(t, manifestReads)
}

func newAvroAssembleFixture(ctx context.Context, segmentIDs ...int64) (*Task, *Job) {
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "test_snapshot"},
	}
	mappings := make([]*datapb.CopySegmentIDMapping, 0, len(segmentIDs))
	for _, segmentID := range segmentIDs {
		snapshotData.Indexes = append(snapshotData.Indexes, &indexpb.IndexInfo{
			IndexID: 1000 + segmentID,
			FieldID: 100,
		})
		snapshotData.Segments = append(snapshotData.Segments, &datapb.SegmentDescription{
			SegmentId:        segmentID,
			PartitionId:      10,
			StorageVersion:   storage.StorageV3,
			ManifestPath:     packed.MarshalManifestPath("files/insert_log/100/10/"+strconv.FormatInt(segmentID, 10), 3),
			ManifestHasIndex: proto.Bool(true),
		})
		mappings = append(mappings, &datapb.CopySegmentIDMapping{
			SourceSegmentId: segmentID,
			TargetSegmentId: 2000 + segmentID,
			PartitionId:     10,
		})
	}

	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Ctx, task.Meta, task.Alloc = ctx, &meta.Meta{}, &EmbeddedAllocator{}
	task.SnapshotMeta = &snapshotReadTarget{}
	task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskNone
	task.Task.Load().IdMappings = mappings
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobNone).(*Job)
	job.SnapshotName = snapshotData.SnapshotInfo.Name
	job.SnapshotCache = &CopySegmentSnapshotCache{data: snapshotData}
	return task, job
}

func TestCopySegmentFieldLogicalSizes(t *testing.T) {
	ctx := context.Background()
	srcSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "other", DataType: schemapb.DataType_Int64},
	}, StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 110, Name: "items", Nullable: true, Fields: []*schemapb.FieldSchema{{FieldID: 111, Name: "price", DataType: schemapb.DataType_Int64}}}}}
	dstSchema := proto.CloneOf(srcSchema)
	dstSchema.Fields[1].Name = "different_field"
	task, job := newAvroAssembleFixture(ctx, 1)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: dstSchema})
	task.Meta = mt
	snapshot := job.SnapshotCache.data
	snapshot.Collection = &datapb.CollectionDescription{Schema: srcSchema}
	source := snapshot.Segments[0]
	source.NumOfRows, source.SegmentLevel, source.ManifestHasIndex = 10, datapb.SegmentLevel_L1, proto.Bool(false)
	source.FieldLogicalSizes = &datapb.FieldLogicalSizes{Version: 1, RowCount: 10, Fields: map[int64]*datapb.FieldLogicalSize{101: {}, 102: {PayloadBytes: 80}, 110: {ValidityBits: 10}, 111: {PayloadBytes: 88}}}
	req, err := AssembleCopySegmentRequest(task, job)
	require.NoError(t, err)
	matched := req.GetSources()[0].GetFieldLogicalSizes()
	require.Len(t, matched.GetFields(), 3)
	require.NotNil(t, matched.GetFields()[101])
	require.NotContains(t, matched.GetFields(), int64(102))
	require.EqualValues(t, 10, matched.GetFields()[110].GetValidityBits())
	require.EqualValues(t, 88, matched.GetFields()[111].GetPayloadBytes())
	// Even equal leaf definitions cease to match if the parent changes nullability.
	dstSchema = proto.CloneOf(dstSchema)
	dstSchema.StructArrayFields[0].Nullable = false
	require.NotContains(t, copyFieldIdentity(srcSchema, dstSchema), int64(111))
	source.FieldLogicalSizes.RowCount++
	require.Nil(t, copySourceFieldSizes(source, copyFieldIdentity(srcSchema, srcSchema)))
	source.FieldLogicalSizes = nil
	require.Nil(t, copySourceFieldSizes(source, copyFieldIdentity(srcSchema, srcSchema)))

	target := RestoredSegmentInfo(source, 100, 10, 2001, "ch1", 1, source.GetStats())
	require.NoError(t, mt.AddSegment(ctx, target))
	result := &datapb.CopySegmentResult{SegmentId: 2001, ImportedRows: 10, ManifestPath: packed.MarshalManifestPath("files/insert_log/100/10/2001", 4), ManifestIndexRewritten: proto.Bool(true), FieldLogicalSizes: matched}
	apply := func() error {
		return mt.UpdateSegmentsInfo(ctx, meta.UpdateBinlogsOperator(2001, nil, nil, nil, nil), meta.UpdateManifest(2001, result.ManifestPath), copiedFieldSizesOperator(task, result))
	}
	require.NoError(t, apply())
	stored := mt.GetSegment(ctx, 2001)
	require.True(t, proto.Equal(matched, meta.SegmentFieldLogicalSizes(stored.SegmentInfo)))
	require.Equal(t, result.ManifestPath, stored.GetFieldLogicalSizesManifest())
	result.ImportedRows--
	require.NoError(t, apply())
	require.Nil(t, mt.GetSegment(ctx, 2001).GetStats().GetFieldLogicalSizes())
}

func TestCopySegmentFieldLogicalSizesReplay(t *testing.T) {
	for _, mode := range []string{"direct", "staged"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, strconv.FormatBool(mode == "staged"))
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			mt, err := meta.NewMeta(ctx, catalog, nil, meta.NewMetaStoreWithCollections(catalog, 100), nil, meta.NoDomainMetas)
			require.NoError(t, err)
			t.Cleanup(mt.CloseManifestCommitExecutor)

			base := "files/insert_log/100/10/2001"
			manifest := packed.MarshalManifestPath(base, 4)
			sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 100, Fields: map[int64]*datapb.FieldLogicalSize{101: {}}}
			result := &datapb.CopySegmentResult{SegmentId: 2001, ImportedRows: 100, ManifestPath: manifest, ManifestIndexRewritten: proto.Bool(true), FieldLogicalSizes: sizes}
			resp := &datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, SegmentResults: []*datapb.CopySegmentResult{result}}

			if mode == "staged" {
				// Pre-persist a legacy CreatesCollection=false job with an installed target
				// segment, persisted Staged group, and InProgress task in the same catalog,
				// then reload to cover crash-recovery replay protection without re-installing.
				target := NewTestCopySegment(2001)
				target.State = commonpb.SegmentState_Flushed
				target.StorageVersion, target.Level, target.IsImporting = storage.StorageV3, datapb.SegmentLevel_L1, true
				target.ManifestPath = manifest
				target.FieldLogicalSizesManifest = manifest
				target.Stats = &datapb.Statistics{FieldLogicalSizes: proto.CloneOf(sizes)}
				require.NoError(t, mt.AddSegment(ctx, target))
				_, staged, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
					GroupID: 1001, SourceJobID: 1001,
					Source: model.SegmentChangeSourceCopySegment, CollectionID: 100, NewSegmentIDs: []int64{2001}, PreserveMemberTimestamps: true,
				}, true)
				require.NoError(t, err)
				require.True(t, staged)
				mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 2001, PartitionId: 10}}
				require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
					JobId: 100, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobExecuting,
					CreatesCollection: false, IdMappings: mappings, TotalSegments: 1,
				})))
				require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
					TaskId: 1001, JobId: 100, CollectionId: 100,
					State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress, IdMappings: mappings,
				})))

				reloadedMeta, err := meta.NewMeta(ctx, catalog, nil, meta.NewMetaStoreWithCollections(catalog, 100), nil, meta.NoDomainMetas)
				require.NoError(t, err)
				t.Cleanup(reloadedMeta.CloseManifestCommitExecutor)
				reloadedCopies, err := NewCopySegmentMeta(ctx, catalog, reloadedMeta, nil, nil, nil)
				require.NoError(t, err)
				reloadedTask := reloadedCopies.GetTask(ctx, 1001).(*Task)
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, reloadedTask.GetState())
				require.NotNil(t, reloadedMeta.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 1001, ""))

				original := proto.CloneOf(reloadedMeta.GetSegment(ctx, 2001).SegmentInfo)
				require.NotNil(t, meta.SegmentFieldLogicalSizes(original).GetFields()[101])
				sizes.Fields[101].PayloadBytes++
				require.ErrorIs(t, SyncCopySegmentTask(ctx, reloadedTask, resp, reloadedCopies, reloadedMeta, nil), merr.ErrDataIntegrity)
				require.False(t, reloadedTask.GetCleanupRequired())
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, reloadedTask.GetState())
				require.True(t, proto.Equal(original, reloadedMeta.GetSegment(ctx, 2001).SegmentInfo))
				// A later revision may have legitimately rewritten field 101; replay now
				// completes through the persisted staged group without overwriting revision 5.
				next := packed.MarshalManifestPath(base, 5)
				require.NoError(t, reloadedMeta.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{SegmentID: 2001, ExpectedManifest: manifest, Mutation: meta.ManifestMutation{Type: meta.ManifestMutationNoop, ManifestPath: next}}))
				require.NoError(t, SyncCopySegmentTask(ctx, reloadedTask, resp, reloadedCopies, reloadedMeta, nil))
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, reloadedTask.GetState())
				require.False(t, reloadedTask.GetCleanupRequired())
				stored := reloadedMeta.GetSegment(ctx, 2001)
				require.Equal(t, next, stored.GetManifestPath())
				require.Zero(t, meta.SegmentFieldLogicalSizes(stored.SegmentInfo).GetFields()[101].GetPayloadBytes())
				return
			}

			copies, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
			require.NoError(t, err)
			require.NoError(t, copies.AddJob(ctx, NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))
			task := CreateTestCopyTask(100, 2001).(*Task)
			task.Meta, task.CopyMeta = mt, copies
			require.NoError(t, copies.AddTask(ctx, task))

			target := NewTestCopySegment(2001)
			target.StorageVersion, target.Level, target.IsImporting = storage.StorageV3, datapb.SegmentLevel_L1, true
			require.NoError(t, mt.AddSegment(ctx, target))
			preCompletion := proto.CloneOf(task.Task.Load())
			sync := func() error { return SyncCopySegmentTask(ctx, task, resp, copies, mt, nil) }
			require.NoError(t, sync())
			require.NoError(t, sync())
			original := proto.CloneOf(mt.GetSegment(ctx, 2001).SegmentInfo)
			require.NotNil(t, meta.SegmentFieldLogicalSizes(original).GetFields()[101])
			sizes.Fields[101].PayloadBytes++
			require.ErrorIs(t, sync(), merr.ErrDataIntegrity)
			require.False(t, task.GetCleanupRequired())
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
			// Lose the task completion marker while the individually finalized target remains.
			require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(preCompletion)))
			copies, err = NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
			require.NoError(t, err)
			task = copies.GetTask(ctx, preCompletion.GetTaskId()).(*Task)
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
			require.ErrorIs(t, sync(), merr.ErrDataIntegrity)
			require.False(t, task.GetCleanupRequired())
			require.True(t, proto.Equal(original, mt.GetSegment(ctx, 2001).SegmentInfo))
			// Cleanup may already be armed from the first successful file
			// publication. The scheduler must not fail its owner on replay.
			require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskCleanup(true)))
			cluster := session.NewCluster(nil)
			queryPatch := mockey.Mock(mockey.GetMethod(cluster, "QueryCopySegment")).Return(resp, nil).Build()
			task.QueryTaskOnWorker(cluster)
			queryPatch.UnPatch()
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
			// A later revision may have legitimately rewritten field 101.
			next := packed.MarshalManifestPath(base, 5)
			require.NoError(t, mt.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{SegmentID: 2001, ExpectedManifest: manifest, Mutation: meta.ManifestMutation{Type: meta.ManifestMutationNoop, ManifestPath: next}}))
			require.NoError(t, sync())
			stored := mt.GetSegment(ctx, 2001)
			require.Equal(t, next, stored.GetManifestPath())
			require.Zero(t, meta.SegmentFieldLogicalSizes(stored.SegmentInfo).GetFields()[101].GetPayloadBytes())
			require.False(t, task.GetCleanupRequired())
		})
	}
}

func TestAssembleCopySegmentRequest_PreCanceledSkipsRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	task, job := newAvroAssembleFixture(ctx, 1)
	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()
	var reads int32
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			atomic.AddInt32(&reads, 1)
			return nil, nil
		}).Build().UnPatch()

	request, err := AssembleCopySegmentRequest(task, job)
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, request)
	assert.Zero(t, atomic.LoadInt32(&reads))
}

func TestAssembleCopySegmentRequest_ManifestFallbackPreservesMappingOrder(t *testing.T) {
	meta.MockManifestIndexSubmissions(t)
	originalConcurrency := Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue("3")
	defer Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue(originalConcurrency)
	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()

	task, job := newAvroAssembleFixture(context.Background(), 1, 2, 3)
	manifestToSegment := make(map[string]int64)
	for _, segment := range job.SnapshotCache.data.Segments {
		manifestToSegment[segment.GetManifestPath()] = segment.GetSegmentId()
	}
	started := make(chan int64, 3)
	completed := make(chan int64, 3)
	releases := map[int64]chan struct{}{1: make(chan struct{}), 2: make(chan struct{}), 3: make(chan struct{})}
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			segmentID := manifestToSegment[manifestPath]
			started <- segmentID
			<-releases[segmentID]
			completed <- segmentID
			return []packed.ManifestIndexInfo{{
				IndexID:               1000 + segmentID,
				BuildID:               3000 + segmentID,
				FieldID:               100,
				IndexName:             "vec_idx",
				IndexType:             "HNSW",
				Path:                  "index_files/" + strconv.FormatInt(3000+segmentID, 10) + "/0/10/" + strconv.FormatInt(segmentID, 10),
				IndexFileKeys:         []string{"index.bin"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
			}}, nil
		}).Build().UnPatch()

	nextID := int64(9001)
	defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (typeutil.UniqueID, error) {
		id := nextID
		nextID++
		return id, nil
	}).Build().UnPatch()

	type assembleResult struct {
		request *datapb.CopySegmentRequest
		err     error
	}
	result := make(chan assembleResult, 1)
	go func() {
		request, err := AssembleCopySegmentRequest(task, job)
		result <- assembleResult{request: request, err: err}
	}()
	seen := make(map[int64]struct{})
	for range 3 {
		select {
		case segmentID := <-started:
			seen[segmentID] = struct{}{}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for parallel manifest reads")
		}
	}
	require.Len(t, seen, 3)
	for _, segmentID := range []int64{3, 2, 1} {
		close(releases[segmentID])
		assert.Equal(t, segmentID, <-completed)
	}
	assembled := <-result
	require.NoError(t, assembled.err)
	require.Len(t, assembled.request.GetSources(), 3)
	require.Len(t, assembled.request.GetTargets(), 3)
	for i, segmentID := range []int64{1, 2, 3} {
		require.Equal(t, segmentID, assembled.request.GetSources()[i].GetSegmentId())
		require.Len(t, assembled.request.GetSources()[i].GetIndexFiles(), 1)
		assert.Equal(t, 3000+segmentID, assembled.request.GetSources()[i].GetIndexFiles()[0].GetBuildID())
		assert.Equal(t, int64(9001+i), assembled.request.GetTargets()[i].GetNewBuildIds()[3000+segmentID])
	}
}

func TestAssembleCopySegmentRequest_ManifestFallbackDrainsAfterError(t *testing.T) {
	meta.MockManifestIndexSubmissions(t)
	originalConcurrency := Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue("2")
	defer Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue(originalConcurrency)
	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()

	task, job := newAvroAssembleFixture(context.Background(), 1, 2)
	manifestToSegment := make(map[string]int64)
	for _, segment := range job.SnapshotCache.data.Segments {
		manifestToSegment[segment.GetManifestPath()] = segment.GetSegmentId()
	}
	sentinel := errors.New("manifest read failed")
	blocked := make(chan struct{})
	release := make(chan struct{})
	var active int32
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			atomic.AddInt32(&active, 1)
			defer atomic.AddInt32(&active, -1)
			if manifestToSegment[manifestPath] == 1 {
				<-blocked // Ensure the peer was accepted before failure cancels admission.
				return nil, sentinel
			}
			close(blocked)
			<-release
			return nil, nil
		}).Build().UnPatch()

	result := make(chan error, 1)
	go func() {
		_, err := AssembleCopySegmentRequest(task, job)
		result <- err
	}()
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the second manifest read")
	}
	select {
	case err := <-result:
		t.Fatalf("assembly returned before the started manifest read drained: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	err := <-result
	require.ErrorIs(t, err, sentinel)
	assert.Zero(t, atomic.LoadInt32(&active))
}

// Strict exclusivity on the copy path: with manifest publication off, the
// worker must receive no target index definitions at all, so it retracts the
// inherited entries and writes none of its own; with it on, the definitions
// flow so the worker can republish.
func (s *CopySegmentTaskSuite) TestBuildCopySegmentTargetIndexes_GatedBySwitch() {
	collectionID := int64(1)
	im := index.CreateTestIndexMeta(s.T(), collectionID, map[int64]*model.Index{
		300: {
			CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "vec_idx",
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}, {Key: "M", Value: "16"}},
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		},
	})
	ms6 := metacache.NewMetaStore(nil)
	m := &meta.Meta{IndexCatalog: im, Segments: meta.NewSegmentsInfo(ms6), MetaStore: ms6}

	s.Nil(buildCopySegmentTargetIndexes(m, im, collectionID, false),
		"with manifest writes off the worker must get no definitions, or it would mint manifest entries the etcd records do not own")

	targets := buildCopySegmentTargetIndexes(m, im, collectionID, true)
	s.Require().Len(targets, 1)
	s.Equal("vec_idx", targets[0].GetIndexName())
	s.EqualValues(300, targets[0].GetIndexId())
	s.Equal("HNSW", targets[0].GetIndexType())
	s.Empty(targets[0].GetProperties())
}

// With manifest publication on, a StorageV3 copy may install an artifact-bearing
// finished record without etcd only when worker evidence proves the entry is
// durable there. Otherwise the task must hard-fail with the upgrade hint.
func (s *CopySegmentTaskSuite) TestValidateCopiedManifestIndexPlacement_FailsWhenEntryMissing() {
	collectionID := int64(1)
	segmentID := int64(105)

	im := index.CreateTestIndexMeta(s.T(), collectionID, map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
	})
	ms7 := metacache.NewMetaStore(nil)
	m := &meta.Meta{IndexCatalog: im, Segments: meta.NewSegmentsInfo(ms7), MetaStore: ms7}
	m.Segments.SetSegment(segmentID, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		NumOfRows:      100,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
	}))

	result := &datapb.CopySegmentResult{
		SegmentId:    segmentID,
		ManifestPath: "files/manifest/105/1",
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
			8001: {FieldId: 101, BuildId: 8001, IndexName: "vec_idx", IndexFilePaths: []string{"HNSW"}},
		},
	}
	task := CreateTestCopyTask(collectionID, segmentID)
	task.(*Task).Task.Load().IndexWriteToManifest = proto.Bool(true)

	// publishedBuilds empty: the old-DataNode shape - a pointer whose index
	// section the copy never rewrote.
	err := validateCopiedManifestIndexPlacement(result, task, m, testCopyIndexMeta(m), nil)
	s.Require().Error(err)
	s.Contains(err.Error(), "predates manifest index republication")
	_, installed := im.SegmentBuildInfo.Get(8001)
	s.False(installed, "no memory-only record may be installed for an entry the manifest does not carry")

	// A record with no target definition is skipped using the same task-local
	// lookup as legacy installation; it does not require a manifest entry.
	result.IndexInfos[8001].IndexName = "unselected_idx"
	s.NoError(validateCopiedManifestIndexPlacement(result, task, m, testCopyIndexMeta(m), nil))
	result.IndexInfos[8001].IndexName = "vec_idx"

	// The control: the same shape dispatched with manifest writes off records to etcd.
	task.(*Task).Task.Load().IndexWriteToManifest = proto.Bool(false)
	s.NoError(validateCopiedManifestIndexPlacement(result, task, m, testCopyIndexMeta(m), nil))
	s.NoError(syncVectorScalarIndexes(context.Background(), result, task, m, testCopyIndexMeta(m), nil, nil))
	_, installed = im.SegmentBuildInfo.Get(8001)
	s.True(installed)
}

func TestAssembleCopySegmentRequest_ExternalAvroIndexes(t *testing.T) {
	for _, layout := range []datapb.SnapshotLayout{datapb.SnapshotLayout_SnapshotLayoutReferenced, datapb.SnapshotLayout_SnapshotLayoutSelfContained} {
		for _, hasIndexes := range []bool{false, true} {
			for _, cached := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/indexes-%t/cached-%t", layout, hasIndexes, cached), func(t *testing.T) {
					root := "moved"
					if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
						root += "/files"
					}
					task, job := newAvroAssembleFixture(context.Background(), 1)
					snapshot := job.SnapshotCache.data
					snapshot.Layout, snapshot.ManifestFormatVersion = layout, snapshotstorage.SnapshotFormatVersion
					segment := snapshot.Segments[0]
					segment.ManifestPath = packed.MarshalManifestPath(root+"/insert_log/100/10/1", 3)
					if hasIndexes {
						segment.IndexFiles = []*indexpb.IndexFilePathInfo{{IndexID: 1001, BuildID: 3001, IndexFilePaths: []string{root + "/index_files/3001/0/10/1/index.bin"}}}
					} else {
						segment.ManifestHasIndex = nil
					}
					before := proto.Clone(segment)
					job.External, job.SnapshotS3Location = true, "s3://foreign/moved/snapshots/100/metadata/1.json"
					if !cached {
						job.SnapshotCache = &CopySegmentSnapshotCache{}
					}
					defer mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{RootPath: "files"}).Build().UnPatch()
					defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) { return 9001, nil }).Build().UnPatch()
					resolves := 0
					defer mockey.Mock(snapshotstorage.ResolveForeignStorage).To(func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
						resolves++
						return &snapshotstorage.ResolvedForeignStorage{}, nil
					}).Build().UnPatch()
					defer mockey.Mock((*snapshotReadTarget).ReadExternalSnapshotDataWithChunkManager).Return(snapshot, nil).Build().UnPatch()
					defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
						t.Error("source native indexes must never be read during request assembly")
						return nil, merr.ErrServiceUnavailable
					}).Build().UnPatch()
					for range 2 {
						req, err := AssembleCopySegmentRequest(task, job)
						require.NoError(t, err)
						require.Equal(t, "s3://foreign/"+root, req.Sources[0].SourceRootPath)
						if hasIndexes {
							require.Equal(t, segment.IndexFiles, req.Sources[0].IndexFiles)
						} else {
							require.Empty(t, req.Sources[0].IndexFiles)
						}
						require.True(t, proto.Equal(before, segment))
						if hasIndexes {
							require.EqualValues(t, 9001, req.Targets[0].NewBuildIds[3001])
						} else {
							require.Empty(t, req.Targets[0].NewBuildIds)
						}
					}
					if cached {
						require.Zero(t, resolves)
					} else {
						require.Equal(t, 1, resolves)
					}
				})
			}
		}
	}
}

// Every result has independent partition/build IDs so publication cannot
// accidentally install one segment's mapping or stats on a different target.
func (s *CopySegmentTaskSuite) newCopiedResultsFixture(count int, version int64) (CopySegmentTask, CopySegmentMeta, *meta.Meta, *datapb.QueryCopySegmentResponse, *mockey.Mocker) {
	ctx := context.Background()
	task, copies, m, resp := s.newCopiedManifestResultFixture()
	m.Ctx = ctx
	s.Require().NoError(copies.AddJob(ctx, NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting)))
	base := resp.SegmentResults[0]
	resp.SegmentResults = nil
	mappings := make([]*datapb.CopySegmentIDMapping, 0, count)
	for i := 0; i < count; i++ {
		id, partition, build := int64(2001+i), int64(10+i), int64(9001+i)
		segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: partition, NumOfRows: int64(100 + i),
			State: commonpb.SegmentState_Importing, IsImporting: true, InsertChannel: "ch1", StorageVersion: version,
		})
		if i == 0 {
			m.Segments.SetSegment(id, segment)
		} else {
			s.Require().NoError(m.AddSegment(ctx, segment))
		}
		result := proto.Clone(base).(*datapb.CopySegmentResult)
		result.SegmentId = id
		result.ManifestPath = packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/100/%d/%d", partition, id), 1)
		result.ManifestIndexBuildIds = []int64{build}
		index := proto.Clone(base.IndexInfos[9001]).(*datapb.VectorScalarIndexInfo)
		index.BuildId = build
		result.IndexInfos = map[int64]*datapb.VectorScalarIndexInfo{build: index}
		result.TextIndexInfos = map[int64]*datapb.TextIndexStats{102: {FieldID: 102, BuildID: build + 1000, Files: []string{fmt.Sprintf("text-%d", id)}}}
		result.JsonKeyIndexInfos = map[int64]*datapb.JsonKeyStats{103: {FieldID: 103, BuildID: build + 2000, Files: []string{fmt.Sprintf("json-%d", id)}}}
		if version < storage.StorageV3 {
			result.ManifestPath, result.ManifestIndexBuildIds, result.ManifestIndexRewritten = "", nil, nil
		}
		resp.SegmentResults = append(resp.SegmentResults, result)
		mappings = append(mappings, &datapb.CopySegmentIDMapping{SourceSegmentId: int64(i + 1), TargetSegmentId: id, PartitionId: partition})
	}
	s.Require().NoError(copies.UpdateTask(ctx, task.GetTaskId(), func(t CopySegmentTask) {
		t.(*Task).Task.Load().IdMappings = mappings
		t.(*Task).Task.Load().IndexWriteToManifest = proto.Bool(true)
	}))
	meta.MockManifestIndexSubmissions(s.T())
	reader := mockey.Mock(packed.GetManifestIndexInfosAsync).To(func(_ context.Context, _ *packed.ManifestIOContext, manifest string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
		for i, result := range resp.SegmentResults {
			if result.ManifestPath == manifest {
				entry := copiedManifestReviewEntry()
				entry.BuildID = int64(9001 + i)
				entry.Path = fmt.Sprintf("files/index_files/%d/0/%d/%d", entry.BuildID, 10+i, result.SegmentId)
				return []packed.ManifestIndexInfo{entry}, nil
			}
		}
		return nil, merr.ErrServiceInternal
	}).Build()
	s.T().Cleanup(func() { reader.UnPatch() })

	return copies.GetTask(ctx, task.GetTaskId()), copies, m, resp, reader
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_ForeignManifestIndexEntryFailsTask() {
	meta.MockManifestIndexSubmissions(s.T())
	ctx := context.Background()
	task, copyMeta, m, resp := s.newCopiedManifestResultFixture()
	resp.SegmentResults[0].ManifestIndexRewritten = nil

	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).Return([]packed.ManifestIndexInfo{
		// The target's own re-derived entry may coexist with the leftover; only
		// the foreign one is the failure.
		copiedManifestReviewEntry(),
		// Inherited from the SOURCE collection - its stored path walks back to
		// the source's artifacts.
		{IndexID: 5001, BuildID: 6001, IndexName: "vec_idx"},
	}, nil).Build().UnPatch()

	err := SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, testCopyIndexMeta(m))
	s.Require().Error(err)
	s.ErrorIs(err, merr.ErrServiceInternal)
	s.Contains(err.Error(), "2001", "the error must name the segment")
	s.Contains(err.Error(), "5001", "the error must name the foreign index ID")

	// The poisoned pointer was never published and the segment was not flushed.
	segment := m.GetSegment(ctx, 2001)
	s.Require().NotNil(segment)
	s.Equal(commonpb.SegmentState_Importing, segment.GetState())
	s.Empty(segment.GetManifestPath())

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Contains(updatedTask.GetReason(), "5001")
}

func copiedManifestReviewEntry() packed.ManifestIndexInfo {
	return packed.ManifestIndexInfo{
		IndexID: 300, BuildID: 9001, FieldID: 101, IndexName: "vec_idx", IndexType: "HNSW",
		Properties: map[string]string{common.IndexTypeKey: "HNSW"},
		Path:       "files/index_files/9001/0/10/2001", IndexFileKeys: []string{"index.bin"},
	}
}

func (s *CopySegmentTaskSuite) TestCopiedManifestRejectsChangedIdentityAndPaths() {
	meta.MockManifestIndexSubmissions(s.T())
	for _, acknowledged := range []bool{false, true} {
		for _, scenario := range []string{"recreated", "index type", "foreign path", "wrong files", "duplicate build", "missing acknowledged build", "unacknowledged build"} {
			s.Run(strconv.FormatBool(acknowledged)+"/"+scenario, func() {
				task, copyMeta, m, resp := s.newCopiedManifestResultFixture()
				result := resp.GetSegmentResults()[0]
				result.ManifestIndexRewritten = nil
				if acknowledged {
					result.ManifestIndexRewritten = proto.Bool(true)
					result.ManifestIndexBuildIds = []int64{9001}
				}
				entry := copiedManifestReviewEntry()
				switch scenario {
				case "recreated":
					s.Require().NoError(testCopyIndexMeta(m).MarkIndexAsDeleted(context.Background(), 100, []int64{300}))
					s.Require().NoError(testCopyIndexMeta(m).CreateIndex(context.Background(), &model.Index{
						CollectionID: 100, FieldID: 101, IndexID: 301, IndexName: "vec_idx",
						IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
					}))
				case "index type":
					entry.IndexType = "IVF_FLAT"
				case "foreign path":
					// IDs collide, but the directory still names the source segment.
					entry.Path = "files/index_files/9001/0/10/9999"
				case "wrong files":
					entry.IndexFileKeys = []string{"other.bin"}
				}
				entries := []packed.ManifestIndexInfo{entry}
				switch scenario {
				case "duplicate build":
					entries = append(entries, entry)
				case "missing acknowledged build":
					result.ManifestIndexRewritten = proto.Bool(true)
					result.ManifestIndexBuildIds = []int64{1234}
				case "unacknowledged build":
					result.ManifestIndexRewritten = proto.Bool(true)
					result.ManifestIndexBuildIds = []int64{9001}
					extra := entry
					extra.BuildID = 9002
					extra.Path = "files/index_files/9002/0/10/2001"
					entries = append(entries, extra)
					info := proto.Clone(result.IndexInfos[9001]).(*datapb.VectorScalarIndexInfo)
					info.BuildId = 9002
					result.IndexInfos[9002] = info
				}
				defer mockey.Mock(packed.GetManifestIndexInfosAsync).Return(entries, nil).Build().UnPatch()
				s.Error(SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, testCopyIndexMeta(m)))
				segment := m.GetSegment(context.Background(), 2001)
				s.Equal(commonpb.SegmentState_Importing, segment.GetState())
				s.False(segment.GetManifestHasIndex())
				s.Empty(testCopyIndexMeta(m).GetSegmentIndexSummaries(100, 2001))
				s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(context.Background(), task.GetTaskId()).GetState())
			})
		}
	}
}

func (s *CopySegmentTaskSuite) TestCopiedManifestIgnoresCollectionProperties() {
	meta.MockManifestIndexSubmissions(s.T())
	for _, acknowledged := range []bool{false, true} {
		for _, legacyProperties := range []bool{false, true} {
			s.Run(strconv.FormatBool(acknowledged)+"/legacyProperties="+strconv.FormatBool(legacyProperties), func() {
				task, copyMeta, m, resp := s.newCopiedManifestResultFixture()
				im := testCopyIndexMeta(m)
				result := resp.GetSegmentResults()[0]
				if acknowledged {
					result.ManifestIndexRewritten = proto.Bool(true)
					result.ManifestIndexBuildIds = []int64{9001}
				}
				// Altering collection parameters must not invalidate an already copied artifact.
				definition := model.CloneIndex(im.GetIndexesForCollection(100, "vec_idx")[0])
				definition.IndexParams = append(definition.IndexParams, &commonpb.KeyValuePair{Key: "mmap.enabled", Value: "true"})
				s.Require().NoError(im.AlterIndex(context.Background(), definition))
				entry := copiedManifestReviewEntry()
				entry.Properties = nil
				if legacyProperties {
					entry.Properties = map[string]string{common.IndexTypeKey: "HNSW", "mmap.enabled": "false", "M": "16"}
				}
				defer mockey.Mock(packed.GetManifestIndexInfosAsync).Return([]packed.ManifestIndexInfo{entry}, nil).Build().UnPatch()
				s.Require().NoError(SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, im))
				s.Equal(commonpb.SegmentState_Flushed, m.GetSegment(context.Background(), result.GetSegmentId()).GetState())
				s.False(im.HasBuildInfo(9001))
				summaries := m.GetSegment(context.Background(), result.GetSegmentId()).GetIndexSummaries()
				s.Require().Len(summaries, 1)
				s.True(summaries[0].GetHasArtifact())
				s.EqualValues(300, summaries[0].GetIndexId())
			})
		}
	}
}

func (s *CopySegmentTaskSuite) TestCopiedManifestKeepsVerifiedIndexIDDuringInstall() {
	ctx := context.Background()
	task, _, m, resp := s.newCopiedManifestResultFixture()
	im := testCopyIndexMeta(m)
	result := resp.GetSegmentResults()[0]
	verified, err := verifyCopiedManifestIndexOwnership(result, task, m, im, m.GetSegment(ctx, result.GetSegmentId()), meta.CreateStorageConfig().GetRootPath(), []packed.ManifestIndexInfo{copiedManifestReviewEntry()})
	s.Require().NoError(err)
	// Recreate after verification but before the summary is installed.
	s.Require().NoError(im.MarkIndexAsDeleted(ctx, 100, []int64{300}))
	s.Require().NoError(im.CreateIndex(ctx, &model.Index{
		CollectionID: 100, FieldID: 101, IndexID: 301, IndexName: "vec_idx",
	}))
	var summaries []*datapb.SegmentIndexSummary
	s.Require().NoError(syncVectorScalarIndexesWithSummary(ctx, result, task, m, im, nil, verified, &summaries))
	s.Require().Len(summaries, 1)
	s.EqualValues(300, summaries[0].GetIndexId(), "the artifact belongs to the retired definition")
	s.False(im.HasBuildInfo(9001))
}

func (s *CopySegmentTaskSuite) TestCopyManifestVerificationParallelAndFailClosed() {
	meta.MockManifestIndexSubmissions(s.T())
	old := Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue("2")
	defer Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue(old)
	task, copies, m, resp := s.newCopiedManifestResultFixture()
	original := resp.GetSegmentResults()[0]
	for _, id := range []int64{2002, 2003} {
		taskProto := task.(*Task).Task.Load()
		taskProto.IdMappings = append(taskProto.IdMappings, &datapb.CopySegmentIDMapping{TargetSegmentId: id})
		segment := m.GetSegment(context.Background(), 2001).Clone()
		segment.ID = id
		s.Require().NoError(m.AddSegment(context.Background(), segment))
		result := proto.Clone(original).(*datapb.CopySegmentResult)
		result.SegmentId = id
		result.ManifestPath = packed.MarshalManifestPath("files/insert_log/100/10/"+strconv.FormatInt(id, 10), 3)
		resp.SegmentResults = append(resp.SegmentResults, result)
	}
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
		started <- struct{}{}
		<-release
		return nil, merr.ErrServiceUnavailable
	}).Build().UnPatch()
	finished := make(chan error, 1)
	go func() { finished <- SyncCopySegmentTask(context.TODO(), task, resp, copies, m, testCopyIndexMeta(m)) }()
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			s.FailNow("verification was not parallel")
		}
	}
	select {
	case <-started:
		s.FailNow("verification exceeded shared budget")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	s.ErrorIs(<-finished, merr.ErrServiceUnavailable)
	for _, id := range []int64{2001, 2002, 2003} {
		s.Equal(commonpb.SegmentState_Importing, m.GetSegment(context.Background(), id).GetState())
	}
	s.True(copies.GetTask(context.Background(), task.GetTaskId()).GetCleanupRequired())
}

func (s *CopySegmentTaskSuite) TestCopiedManifestEmptyAndExplicitFailure() {
	meta.MockManifestIndexSubmissions(s.T())
	for _, scenario := range []string{"legacy empty", "acknowledged empty", "explicit failure", "no manifest"} {
		s.Run(scenario, func() {
			task, copies, m, resp := s.newCopiedManifestResultFixture()
			result := resp.SegmentResults[0]
			result.IndexInfos, result.ManifestIndexBuildIds = nil, nil
			result.ManifestIndexRewritten = nil
			switch scenario {
			case "acknowledged empty":
				result.ManifestIndexRewritten = proto.Bool(true)
			case "explicit failure":
				result.ManifestIndexRewritten = proto.Bool(false)
			case "no manifest":
				result.ManifestPath = ""
			}
			reader := mockey.Mock(packed.GetManifestIndexInfosAsync).Return(nil, nil).Build()
			defer reader.UnPatch()
			err := SyncCopySegmentTask(context.TODO(), task, resp, copies, m, testCopyIndexMeta(m))
			if scenario == "explicit failure" {
				s.ErrorContains(err, "rewrite was not completed")
				s.Equal(commonpb.SegmentState_Importing, m.GetSegment(context.Background(), 2001).GetState())
				s.True(m.GetSegment(context.Background(), 2001).GetIsImporting())
			} else {
				s.NoError(err)
				s.Equal(commonpb.SegmentState_Flushed, m.GetSegment(context.Background(), 2001).GetState())
				s.True(m.GetSegment(context.Background(), 2001).GetIsImporting())
			}
			if scenario == "legacy empty" {
				s.Equal(1, reader.Times())
			} else {
				s.Zero(reader.Times())
			}
		})
	}
}

func (s *CopySegmentTaskSuite) TestQueryCompletedCopyRetriesCleanupIntentFailure() {
	task := CreateTestCopyTask(100, 2001).(*Task)
	copies, m := NewCopySegmentTaskTestMeta(s.T(), task)
	s.Require().NoError(m.AddSegment(context.Background(), NewTestCopySegment(2001)))
	s.Require().NoError(copies.UpdateTask(context.Background(), task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress)))
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(&datapb.QueryCopySegmentResponse{
		State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 2001, ImportedRows: 100}},
	}, nil)
	var updateOrigin func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
	failure := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&updateOrigin).
		To(func(kc *kvdatacoord.Catalog, ctx context.Context, actions ...metastore.UpdateAction) error {
			if metastore.Writes(actions, metastore.CopySegmentTaskType) {
				return merr.ErrServiceUnavailable
			}
			return updateOrigin(kc, ctx, actions...)
		}).Build()
	defer failure.UnPatch()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
	s.Equal(commonpb.SegmentState_Importing, m.GetSegment(context.Background(), 2001).GetState())
	s.False(task.GetCleanupRequired())
	failure.UnPatch()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
	s.False(task.GetCleanupRequired())
}

func TestCopyTaskPinsSegmentIndexLayout(t *testing.T) {
	task := CreateTestCopyTask(100, 2001).(*Task)
	UpdateCopyTaskIndexWriteToManifest(true)(task)
	version, known := task.Clone().GetIndexStorePathVersion()
	require.True(t, known)
	require.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, version)
	// Old durable tasks preserve absence instead of silently changing layouts.
	old := CreateTestCopyTask(100, 2001).(*Task)
	old.Task.Load().IndexWriteToManifest = proto.Bool(true)
	_, known = old.GetIndexStorePathVersion()
	require.False(t, known)
}

func TestCopiedSegmentIndexType(t *testing.T) {
	for _, indexType := range []string{"", "HNSW_SQ"} {
		t.Run("type="+indexType, func(t *testing.T) {
			ctx := context.Background()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			im := index.CreateTestIndexMeta(t, 1, map[int64]*model.Index{
				300: {
					CollectionID: 1, FieldID: 101, IndexID: 300, IndexName: "custom_vector",
					IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
				},
			}, catalog)
			store := metacache.NewMetaStore(catalog)
			m := &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store}
			segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 100, CollectionID: 1, PartitionID: 10,
				NumOfRows: 4096, StorageVersion: storage.StorageV3,
				ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/100", 1),
			})
			m.Segments.SetSegment(100, segment)
			task := CreateTestCopyTask(1, 100)
			info := &datapb.VectorScalarIndexInfo{
				FieldId: 101, IndexId: 200, BuildId: 5001,
				IndexName: "custom_vector", IndexType: indexType, Version: 1,
				IndexFilePaths: []string{"index.bin"}, IndexSize: 1024,
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			}
			result := &datapb.CopySegmentResult{
				SegmentId: 100, ImportedRows: 4096,
				IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{5001: info},
			}
			effectiveType := indexType
			if effectiveType == "" {
				effectiveType = "HNSW"
			}
			entry := packed.ManifestIndexInfo{
				IndexID: 300, FieldID: 101, BuildID: 5001,
				IndexName: "custom_vector", IndexType: effectiveType, IndexVersion: 1,
				Path: "files/insert_log/1/10/100/_index/5001/1", IndexFileKeys: []string{"index.bin"},
				IndexStorePathVersion: info.IndexStorePathVersion,
				Properties:            map[string]string{common.IndexTypeKey: effectiveType},
			}
			verified, err := verifyCopiedManifestIndexOwnership(result, task, m, im, segment, "files", []packed.ManifestIndexInfo{entry})
			require.NoError(t, err)
			require.NoError(t, syncVectorScalarIndexes(ctx, result, task, m, im, nil, nil))
			restored, ok := im.GetIndexJob(5001)
			require.True(t, ok)
			assert.Equal(t, indexType, restored.IndexType)
			assert.EqualValues(t, 300, restored.IndexID)
			assert.Equal(t, indexType, model.UnmarshalSegmentIndexModel(model.MarshalSegmentIndexModel(restored)).IndexType)

			var summaries []*datapb.SegmentIndexSummary
			require.NoError(t, syncVectorScalarIndexesWithSummary(ctx, result, task, m, im, nil, verified, &summaries))
			require.Len(t, summaries, 1)
			assert.Equal(t, indexType, summaries[0].GetIndexType())
			assert.EqualValues(t, 300, summaries[0].GetIndexId())

			entry.IndexType = "wrong_type"
			entry.Properties[common.IndexTypeKey] = "wrong_type"
			_, err = verifyCopiedManifestIndexOwnership(result, task, m, im, segment, "files", []packed.ManifestIndexInfo{entry})
			require.Error(t, err)
			entry.IndexType = effectiveType
			entry.Properties[common.IndexTypeKey] = effectiveType
			entry.Properties["M"] = "unexpected"
			_, err = verifyCopiedManifestIndexOwnership(result, task, m, im, segment, "files", []packed.ManifestIndexInfo{entry})
			require.NoError(t, err)
		})
	}
}

func testCopyIndexMeta(m *meta.Meta) *index.IndexMeta {
	if m == nil {
		return nil
	}
	im, _ := m.IndexCatalog.(*index.IndexMeta)
	return im
}

type snapshotReadTarget struct{ SnapshotSource }

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_NewCollectionRemainsImporting() {
	ctx := context.Background()
	task, copies, m, resp, _ := s.newCopiedResultsFixture(2, storage.StorageV3)
	job := copies.GetJob(ctx, task.GetJobId()).Clone().(*Job)
	job.CreatesCollection = true
	s.Require().NoError(copies.AddJob(ctx, job))
	s.Require().NoError(SyncCopySegmentTask(context.TODO(), task, resp, copies, m, testCopyIndexMeta(m)))
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copies.GetTask(ctx, task.GetTaskId()).GetState())
	persisted, err := metastore.ListSegments(ctx, m.Catalog, task.GetCollectionId(), "")
	s.Require().NoError(err)
	s.Len(persisted, 2)
	for _, result := range resp.SegmentResults {
		segment := m.GetSegment(ctx, result.GetSegmentId())
		s.True(segment.GetIsImporting())
		s.Len(segment.GetIndexSummaries(), 1)
	}
	for _, segment := range persisted {
		s.True(segment.GetIsImporting())
	}
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_RejectsMissingParentJob() {
	for _, enabled := range []bool{false, true} {
		s.Run("segmentChange="+strconv.FormatBool(enabled), func() {
			setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, strconv.FormatBool(enabled))
			ctx := context.Background()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			mt, err := meta.NewMeta(ctx, catalog, nil, meta.NewMetaStoreWithCollections(catalog, 1), nil, meta.NoDomainMetas)
			s.Require().NoError(err)
			s.T().Cleanup(mt.CloseManifestCommitExecutor)
			s.Require().NoError(mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 101, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
				State: commonpb.SegmentState_Importing, Level: datapb.SegmentLevel_L1, IsImporting: true, NumOfRows: 10,
			})))
			copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
			s.Require().NoError(err)
			task := CreateTestCopyTask(1, 101)
			s.Require().NoError(copyMeta.AddTask(ctx, task))
			resp := &datapb.QueryCopySegmentResponse{
				State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
				SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 101}},
			}

			err = SyncCopySegmentTask(ctx, task, resp, copyMeta, mt, nil)
			s.Require().ErrorContains(err, "copy segment job 100 not found")
			s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, task.GetTaskId()).GetState())
			s.Equal(commonpb.SegmentState_Importing, mt.GetSegment(ctx, 101).GetState())
			s.True(mt.GetSegment(ctx, 101).GetIsImporting())
			s.Nil(mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""))
		})
	}
}

func TestInstallCopySegmentResultPreservesV3Stats(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Name: "v3_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	newHarness := func(seg *meta.SegmentInfo) (*meta.Meta, CopySegmentMeta, CopySegmentTask, *index.IndexMeta) {
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		store := metacache.NewMetaStore(catalog)
		mt := &meta.Meta{
			Ctx:       ctx,
			Catalog:   catalog,
			MetaStore: store,
			Segments:  meta.NewSegmentsInfo(store),
		}
		mt.AddCollection(&meta.CollectionInfo{ID: seg.GetCollectionID(), Schema: schema})
		require.NoError(t, mt.AddSegment(ctx, seg))
		copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
		require.NoError(t, err)
		job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.CollectionId = seg.GetCollectionID()
		require.NoError(t, copyMeta.AddJob(ctx, job))
		task := CreateTestCopyTask(seg.GetCollectionID(), seg.GetID()).(*Task)
		require.NoError(t, copyMeta.AddTask(ctx, task))
		im := index.CreateTestIndexMeta(t, seg.GetCollectionID(), nil, catalog)
		return mt, copyMeta, task, im
	}

	t.Run("V3 empty result binlogs preserves pre-registered Stats", func(t *testing.T) {
		expectedStats := &datapb.Statistics{
			InsertBinlogSize:  512 << 20,
			StatsBinlogSize:   4 << 20,
			DeltaBinlogSize:   1 << 20,
			DeleteNumRows:     25,
			InsertBinlogCount: 3,
			DeltaBinlogCount:  2,
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 0, FieldIds: []int64{100}, MemorySize: 8 << 20},
					{GroupId: 1, FieldIds: []int64{101}, MemorySize: 504 << 20},
				},
			},
		}
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2001, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 100000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: expectedStats,
		})
		mt, copyMeta, task, im := newHarness(seg)
		result := &datapb.CopySegmentResult{
			SegmentId:    2001,
			ImportedRows: 100000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2001", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2001)
		require.NotNil(t, got)
		assert.Equal(t, commonpb.SegmentState_Flushed, got.GetState())
		assert.True(t, proto.Equal(expectedStats, got.GetStats()))
		assert.Equal(t, int64((512<<20)+(4<<20)+(1<<20)), got.GetSegmentSize())
	})

	t.Run("V3 partial result binlogs does not overwrite pre-registered Stats", func(t *testing.T) {
		expectedStats := &datapb.Statistics{
			InsertBinlogSize: 910 << 20,
		}
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2002, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 100000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: expectedStats,
		})
		mt, copyMeta, task, im := newHarness(seg)
		result := &datapb.CopySegmentResult{
			SegmentId:    2002,
			ImportedRows: 100000,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 102,
				Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 1000, MemorySize: 10 << 20}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2002", 3),
		}
		require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2002)
		require.NotNil(t, got)
		assert.Equal(t, int64(910<<20), got.GetStats().GetInsertBinlogSize())
		assert.Nil(t, got.GetStats().GetLoadResource(), "partial-row result binlogs must not leak partial LoadResource")
		assert.Zero(t, got.GetStats().GetInsertBinlogCount())
		assert.Nil(t, got.GetStats().GetNullCounts())
	})

	t.Run("rolling upgrade fallback estimates insert size when pre-upgrade V3 segment lacks Stats", func(t *testing.T) {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2003, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg)
		result := &datapb.CopySegmentResult{
			SegmentId:    2003,
			ImportedRows: 10000,
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{LogID: 5, EntriesNum: 7, MemorySize: 2048}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2003", 1),
		}
		require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2003)
		require.NotNil(t, got)
		// Int64 (8B) + FloatVector dim=128 (512B) = 520 B/row * 10,000 rows.
		assert.Equal(t, int64(5_200_000), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(7), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(2048), got.GetStats().GetDeltaBinlogSize())
	})

	t.Run("rolling upgrade positive partial backfilled binlogs uses max of measured and schema estimate", func(t *testing.T) {
		// Target registered by old DataCoord without Stats; worker returns a single
		// positive-sized schema-backfilled column group (incomplete coverage, 80 KB < 5.2 MB estimate).
		segSmallPartial := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2007, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(segSmallPartial)
		resSmall := &datapb.CopySegmentResult{
			SegmentId:    2007,
			ImportedRows: 10000,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 102,
				Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 10000, MemorySize: 80_000}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2007", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, resSmall, task, copyMeta, mt, im, nil))
		gotSmall := mt.GetSegment(ctx, 2007)
		require.NotNil(t, gotSmall)
		assert.Equal(t, int64(5_200_000), gotSmall.GetStats().GetInsertBinlogSize())
		assert.Nil(t, gotSmall.GetStats().GetLoadResource(), "partial backfilled column group must not leak partial LoadResource")
		assert.Equal(t, int64(1), gotSmall.GetStats().GetInsertBinlogCount())

		// When the single backfilled group is larger than the schema estimate (8 MB > 5.2 MB),
		// keep the larger measured byte count.
		segLargePartial := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2008, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt2, copyMeta2, task2, im2 := newHarness(segLargePartial)
		resLarge := &datapb.CopySegmentResult{
			SegmentId:    2008,
			ImportedRows: 10000,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 102,
				Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 10000, MemorySize: 8_000_000}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2008", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, resLarge, task2, copyMeta2, mt2, im2, nil))
		gotLarge := mt2.GetSegment(ctx, 2008)
		require.NotNil(t, gotLarge)
		assert.Equal(t, int64(8_000_000), gotLarge.GetStats().GetInsertBinlogSize())
		assert.Nil(t, gotLarge.GetStats().GetLoadResource())
		assert.Equal(t, int64(1), gotLarge.GetStats().GetInsertBinlogCount())

		// Delete-only preserved Stats (InsertBinlogSize == 0) with positive partial backfilled group
		// keeps delete counters while applying the schema estimate floor.
		segDeleteOnly := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2009, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: &datapb.Statistics{
				InsertBinlogSize: 0,
				DeleteNumRows:    50,
				DeltaBinlogSize:  1024,
				DeltaBinlogCount: 1,
			},
		})
		mt3, copyMeta3, task3, im3 := newHarness(segDeleteOnly)
		resDeleteOnly := &datapb.CopySegmentResult{
			SegmentId:    2009,
			ImportedRows: 10000,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 102,
				Binlogs: []*datapb.Binlog{{LogID: 3, EntriesNum: 10000, MemorySize: 80_000}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2009", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, resDeleteOnly, task3, copyMeta3, mt3, im3, nil))
		gotDeleteOnly := mt3.GetSegment(ctx, 2009)
		require.NotNil(t, gotDeleteOnly)
		assert.Equal(t, int64(5_200_000), gotDeleteOnly.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(50), gotDeleteOnly.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(1024), gotDeleteOnly.GetStats().GetDeltaBinlogSize())
	})

	t.Run("backfilled insert size caps against int64 GetSegmentSize overflow", func(t *testing.T) {
		segOverflow := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2012, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: &datapb.Statistics{
				StatsBinlogSize: math.MaxInt64 - 1000,
				DeltaBinlogSize: 500,
			},
		})
		mt, copyMeta, task, im := newHarness(segOverflow)
		res := &datapb.CopySegmentResult{
			SegmentId:    2012,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2012", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2012)
		require.NotNil(t, got)
		assert.Equal(t, int64(500), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(math.MaxInt64), got.GetSegmentSize())
	})

	t.Run("nil preserved with zero-memory partial binlogs and missing schema clears unfiltered operator stats", func(t *testing.T) {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2013, CollectionID: 99, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		store := metacache.NewMetaStore(catalog)
		mt := &meta.Meta{
			Ctx:       ctx,
			Catalog:   catalog,
			MetaStore: store,
			Segments:  meta.NewSegmentsInfo(store),
		}
		require.NoError(t, mt.AddSegment(ctx, seg))
		copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
		require.NoError(t, err)
		job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.CollectionId = 99
		require.NoError(t, copyMeta.AddJob(ctx, job))
		task := CreateTestCopyTask(99, 2013).(*Task)
		require.NoError(t, copyMeta.AddTask(ctx, task))
		im := index.CreateTestIndexMeta(t, 99, nil, catalog)

		res := &datapb.CopySegmentResult{
			SegmentId:    2013,
			ImportedRows: 10000,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 102,
				Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 500, MemorySize: 0}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/99/10/2013", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2013)
		require.NotNil(t, got)
		assert.Zero(t, got.GetStats().GetInsertBinlogSize())
		assert.Zero(t, got.GetStats().GetInsertBinlogCount())
		assert.Nil(t, got.GetStats().GetLoadResource())
		assert.Nil(t, got.GetStats().GetNullCounts())
	})

	t.Run("rolling upgrade older DataNode preserves full-row Avro binlog metadata", func(t *testing.T) {
		nullableSchema := &schemapb.CollectionSchema{
			Name: "v3_nullable_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				},
			},
		}
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2014, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg)
		mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: nullableSchema})
		rawBinlogs := []*datapb.FieldBinlog{
			{
				FieldID: 0, ChildFields: []int64{0, 1, 100}, Format: "vortex",
				Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 10000, TimestampFrom: 100, TimestampTo: 200, MemorySize: 160000}},
			},
			{
				FieldID: 101, ChildFields: []int64{101}, Format: "vortex",
				Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 10000, TimestampFrom: 100, TimestampTo: 200, MemorySize: 320000}},
			},
		}
		avroRoundTripped := make([]*datapb.FieldBinlog, 0, len(rawBinlogs))
		for _, fb := range rawBinlogs {
			avroRoundTripped = append(avroRoundTripped, snapshotformat.AvroToFieldBinlog(snapshotformat.FieldBinlogToAvro(fb)))
		}
		res := &datapb.CopySegmentResult{
			SegmentId:    2014,
			ImportedRows: 10000,
			Binlogs:      avroRoundTripped,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2014", 2),
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2014)
		require.NotNil(t, got)
		nullCount, hasVecNullCount := got.GetStats().GetNullCounts()[101]
		assert.True(t, hasVecNullCount)
		assert.Zero(t, nullCount)
		assert.Equal(t, int64(2), got.GetStats().GetInsertBinlogCount())
		assert.Equal(t, []string{"vortex"}, got.GetStats().GetFormats())
		assert.Equal(t, uint64(100), got.GetStats().GetTimestampFrom())
		assert.Equal(t, uint64(200), got.GetStats().GetTimestampTo())
		assert.NotEmpty(t, got.GetStats().GetTimestampQuantiles())
		assert.Nil(t, got.GetStats().GetLoadResource())
		assert.Greater(t, got.GetStats().GetInsertBinlogSize(), int64(0))
	})

	t.Run("worker deduplicated delta stats not overwritten by raw PB deltalogs and fills PB statslogs", func(t *testing.T) {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2015, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg)
		res := &datapb.CopySegmentResult{
			SegmentId:    2015,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2015", 3),
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{
					{LogID: 1, EntriesNum: 100, MemorySize: 1024, TimestampFrom: 500, TimestampTo: 600},
					{LogID: 2, EntriesNum: 20, MemorySize: 512, TimestampFrom: 300, TimestampTo: 900},
					{LogID: 3, EntriesNum: 50, MemorySize: 256, TimestampFrom: 100, TimestampTo: 1000},
				},
			}},
			Statslogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: 11, MemorySize: 4096}},
			}},
			Bm25Logs: []*datapb.FieldBinlog{{
				FieldID: 101,
				Binlogs: []*datapb.Binlog{{LogID: 12, MemorySize: 2048}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize:   10 << 20,
				InsertBinlogCount:  2,
				DeleteNumRows:      120,
				DeltaBinlogCount:   2,
				DeltaBinlogSize:    1536,
				DeltaTimestampFrom: 300,
				DeltaTimestampTo:   900,
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2015)
		require.NotNil(t, got)
		assert.Equal(t, int64(120), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(2), got.GetStats().GetDeltaBinlogCount())
		assert.Equal(t, int64(1536), got.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, uint64(300), got.GetStats().GetDeltaTimestampFrom())
		assert.Equal(t, uint64(900), got.GetStats().GetDeltaTimestampTo())
		assert.Equal(t, int64(6144), got.GetStats().GetStatsBinlogSize())
	})

	t.Run("incomplete schema-materialization Stats replaced by recomputed worker Stats", func(t *testing.T) {
		evolvedSchema := &schemapb.CollectionSchema{
			Name: "v3_materialized_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true},
				{FieldID: 102, Name: "added_scalar", DataType: schemapb.DataType_Int64, Nullable: true},
			},
		}
		partialStats := &datapb.Statistics{
			InsertBinlogSize:  80_000,
			InsertBinlogCount: 1,
			NullCounts:        map[int64]int64{102: 50},
			DeleteNumRows:     15,
			DeltaBinlogCount:  1,
			DeltaBinlogSize:   512,
		}
		assert.True(t, isIncompleteInsertStats(partialStats, evolvedSchema))

		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2016, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: partialStats,
		})
		mt, copyMeta, task, im := newHarness(seg)
		mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: evolvedSchema})
		res := &datapb.CopySegmentResult{
			SegmentId:    2016,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2016", 4),
			Stats: &datapb.Statistics{
				InsertBinlogSize:   5_280_000,
				InsertBinlogCount:  3,
				TimestampFrom:      100,
				TimestampTo:        200,
				TimestampQuantiles: []int64{120, 140, 160, 180, 200},
				NullCounts:         map[int64]int64{0: 0, 1: 0, 100: 0, 101: 0, 102: 50},
				Formats:            []string{"parquet"},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 240_000},
						{GroupId: 1, FieldIds: []int64{101}, MemorySize: 4_960_000},
						{GroupId: 2, FieldIds: []int64{102}, MemorySize: 80_000},
					},
				},
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2016)
		require.NotNil(t, got)
		assert.Equal(t, int64(5_280_000), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(3), got.GetStats().GetInsertBinlogCount())
		assert.Equal(t, int64(0), got.GetStats().GetNullCounts()[101])
		assert.Equal(t, int64(50), got.GetStats().GetNullCounts()[102])
		assert.Equal(t, uint64(100), got.GetStats().GetTimestampFrom())
		assert.Equal(t, uint64(200), got.GetStats().GetTimestampTo())
		require.Len(t, got.GetStats().GetLoadResource().GetColumnGroups(), 3)
		assert.Equal(t, int64(15), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(512), got.GetStats().GetDeltaBinlogSize())
		assert.False(t, isIncompleteInsertStats(got.GetStats(), evolvedSchema))
	})

	t.Run("V3 post-restart partial deltalogs and statslogs with non-empty binlogs do not overwrite cumulative Stats", func(t *testing.T) {
		// Manifest holds historical deltalogs A+B (1,000 rows) plus post-restart C (10 rows),
		// so snapshot Stats records 1,010 deleted rows while in-memory result arrays only carry C.
		cumulativeStats := &datapb.Statistics{
			InsertBinlogSize:   384 << 20,
			StatsBinlogSize:    101 << 10,
			InsertBinlogCount:  4,
			DeleteNumRows:      1010,
			DeltaBinlogSize:    101 << 10,
			DeltaBinlogCount:   3,
			DeltaTimestampFrom: 100,
			DeltaTimestampTo:   300,
		}
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2010, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: cumulativeStats,
		})
		mt, copyMeta, task, im := newHarness(seg)
		res := &datapb.CopySegmentResult{
			SegmentId:    2010,
			ImportedRows: 10000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 10000, MemorySize: 80_000}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 10000, MemorySize: 5_120_000}}},
			},
			Statslogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 3, MemorySize: 1 << 10}}},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 4, EntriesNum: 10, MemorySize: 1 << 10, TimestampFrom: 290, TimestampTo: 300}}},
			},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2010", 4),
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2010)
		require.NotNil(t, got)
		assert.Equal(t, int64(384<<20), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(4), got.GetStats().GetInsertBinlogCount())
		assert.Equal(t, int64(101<<10), got.GetStats().GetStatsBinlogSize())
		assert.Equal(t, int64(1010), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(101<<10), got.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, int64(3), got.GetStats().GetDeltaBinlogCount())
		assert.Equal(t, uint64(100), got.GetStats().GetDeltaTimestampFrom())

		// Delete-only preserved Stats (InsertBinlogSize == 0, DeleteNumRows == 1,010) with
		// recomputed worker Stats fills InsertBinlogSize and row metadata from worker Stats
		// while preserving cumulative 1,010 deletes.
		segDeleteOnlyComplete := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2011, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: &datapb.Statistics{
				DeleteNumRows:    1010,
				DeltaBinlogSize:  101 << 10,
				DeltaBinlogCount: 3,
			},
		})
		mt2, copyMeta2, task2, im2 := newHarness(segDeleteOnlyComplete)
		resComplete := &datapb.CopySegmentResult{
			SegmentId:    2011,
			ImportedRows: 10000,
			Deltalogs: []*datapb.FieldBinlog{
				{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 4, EntriesNum: 10, MemorySize: 1 << 10}}},
			},
			Stats: &datapb.Statistics{
				InsertBinlogSize:  4_080_000,
				InsertBinlogCount: 2,
				TimestampFrom:     100,
				TimestampTo:       200,
				Formats:           []string{"parquet"},
			},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2011", 4),
		}
		require.NoError(t, installCopySegmentResult(ctx, resComplete, task2, copyMeta2, mt2, im2, nil))
		got2 := mt2.GetSegment(ctx, 2011)
		require.NotNil(t, got2)
		assert.Equal(t, int64(4_080_000), got2.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(2), got2.GetStats().GetInsertBinlogCount())
		assert.Equal(t, uint64(100), got2.GetStats().GetTimestampFrom())
		assert.Equal(t, int64(1010), got2.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(101<<10), got2.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, int64(3), got2.GetStats().GetDeltaBinlogCount())
	})

	t.Run("V2 and V3 L0 segments keep UpdateBinlogsOperator behavior", func(t *testing.T) {
		v2Seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2004, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 100, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV2,
		})
		mt, copyMeta, task, im := newHarness(v2Seg)
		result := &datapb.CopySegmentResult{
			SegmentId: 2004, ImportedRows: 100,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 4096}},
			}},
		}
		require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil))
		assert.Equal(t, int64(4096), mt.GetSegment(ctx, 2004).GetStats().GetInsertBinlogSize())

		l0Seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2005, CollectionID: 1, PartitionID: -1, InsertChannel: "ch1",
			NumOfRows: 0, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV3,
		})
		mt2, copyMeta2, task2, im2 := newHarness(l0Seg)
		l0Res := &datapb.CopySegmentResult{
			SegmentId: 2005,
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 12, MemorySize: 512}},
			}},
		}
		require.NoError(t, installCopySegmentResult(ctx, l0Res, task2, copyMeta2, mt2, im2, nil))
		assert.Equal(t, int64(0), mt2.GetSegment(ctx, 2005).GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(12), mt2.GetSegment(ctx, 2005).GetStats().GetDeleteNumRows())

		// Manifest-backed V3 L0 segment with empty result Deltalogs preserves pre-registered delta stats.
		l0ManifestSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2006, CollectionID: 1, PartitionID: -1, InsertChannel: "ch1",
			NumOfRows: 0, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV3,
			Stats: &datapb.Statistics{
				DeltaBinlogSize:  8192,
				DeleteNumRows:    500,
				DeltaBinlogCount: 2,
			},
		})
		mt3, copyMeta3, task3, im3 := newHarness(l0ManifestSeg)
		l0ManifestRes := &datapb.CopySegmentResult{
			SegmentId:    2006,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/-1/2006", 1),
		}
		require.NoError(t, installCopySegmentResult(ctx, l0ManifestRes, task3, copyMeta3, mt3, im3, nil))
		gotL0 := mt3.GetSegment(ctx, 2006)
		assert.Equal(t, int64(8192), gotL0.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, int64(500), gotL0.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(2), gotL0.GetStats().GetDeltaBinlogCount())
	})

	t.Run("legacy 3.07 restarted snapshot recovers exact physical stats from worker manifest copy", func(t *testing.T) {
		// Pre-Stats snapshot (preserved == nil) after DataCoord restart: PB binlogs are empty
		// and PB deltalogs only hold the post-restart delta D2 (20 rows), while the worker read
		// the copied manifest containing D1+D2 (1,020 rows), bloom+BM25 stats (4 KiB), and column files (40 MiB).
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2020, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg)
		res := &datapb.CopySegmentResult{
			SegmentId:    2020,
			ImportedRows: 10000,
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{LogID: 9, EntriesNum: 20, MemorySize: 512, TimestampFrom: 500, TimestampTo: 600}},
			}},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2020", 4),
			Stats: &datapb.Statistics{
				InsertBinlogSize:  40 << 20,
				InsertBinlogCount: 2,
				StatsBinlogSize:   4096,
				DeleteNumRows:     1020,
				DeltaBinlogCount:  2,
				DeltaBinlogSize:   8192,
				Formats:           []string{"parquet"},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: 2 << 20},
						{GroupId: 1, FieldIds: []int64{101}, MemorySize: 38 << 20},
					},
				},
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2020)
		require.NotNil(t, got)
		assert.Equal(t, int64(40<<20), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(2), got.GetStats().GetInsertBinlogCount())
		assert.Equal(t, int64(4096), got.GetStats().GetStatsBinlogSize())
		assert.Equal(t, int64(1020), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(2), got.GetStats().GetDeltaBinlogCount())
		assert.Equal(t, int64(8192), got.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, uint64(500), got.GetStats().GetDeltaTimestampFrom())
		assert.Equal(t, uint64(600), got.GetStats().GetDeltaTimestampTo())
		assert.Equal(t, []string{"parquet"}, got.GetStats().GetFormats())
		require.Len(t, got.GetStats().GetLoadResource().GetColumnGroups(), 2)
		assert.Equal(t, int64(38<<20), got.GetStats().GetLoadResource().GetColumnGroups()[1].GetMemorySize())

		// Legacy cross-cluster V3 L0 segment with empty Deltalogs recovers exact deletes from worker Stats.
		l0Seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2021, CollectionID: 1, PartitionID: -1, InsertChannel: "ch1",
			NumOfRows: 0, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV3,
		})
		mtL0, copyMetaL0, taskL0, imL0 := newHarness(l0Seg)
		l0Res := &datapb.CopySegmentResult{
			SegmentId:    2021,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/-1/2021", 2),
			Stats: &datapb.Statistics{
				DeleteNumRows:    5000,
				DeltaBinlogCount: 3,
				DeltaBinlogSize:  65536,
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, l0Res, taskL0, copyMetaL0, mtL0, imL0, nil))
		gotL0 := mtL0.GetSegment(ctx, 2021)
		require.NotNil(t, gotL0)
		assert.Equal(t, int64(0), gotL0.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(5000), gotL0.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(3), gotL0.GetStats().GetDeltaBinlogCount())
		assert.Equal(t, int64(65536), gotL0.GetStats().GetDeltaBinlogSize())
	})

	t.Run("legacy Spark-backfilled snapshot trusts recomputed worker Stats over stale PB binlogs", func(t *testing.T) {
		// Legacy snapshot without Stats: stale PB binlogs only cover pk (100) + 8D vec (101) (~4 MB),
		// while Spark backfill added a nullable 128D vector (102, ~51 MB) into the pinned manifest.
		// The worker scans the copied manifest data once and reports exact uncompressed stats for all 3 groups.
		nullableSchema := &schemapb.CollectionSchema{
			Name: "v3_backfill_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 101, Name: "vec8", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
				},
				{
					FieldID: 102, Name: "opt_vec128", DataType: schemapb.DataType_FloatVector, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				},
			},
		}
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2022, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 100000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg)
		mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: nullableSchema})
		res := &datapb.CopySegmentResult{
			SegmentId:    2022,
			ImportedRows: 100000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100000, MemorySize: 800_000, TimestampFrom: 10, TimestampTo: 20}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 100000, MemorySize: 3_200_000}}},
			},
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2022", 3),
			Stats: &datapb.Statistics{
				InsertBinlogSize:   55_200_000, // exact uncompressed sum across all 3 groups including backfilled 128D vec
				InsertBinlogCount:  3,
				StatsBinlogSize:    4096,
				DeleteNumRows:      1020,
				DeltaBinlogCount:   1,
				DeltaBinlogSize:    12_000,
				TimestampFrom:      10,
				TimestampTo:        20,
				TimestampQuantiles: []int64{12, 14, 16, 18, 20},
				DeltaTimestampFrom: 30,
				DeltaTimestampTo:   40,
				NullCounts:         map[int64]int64{100: 0, 101: 0, 102: 7500},
				Formats:            []string{"parquet"},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: 800_000},
						{GroupId: 1, FieldIds: []int64{101}, MemorySize: 3_200_000},
						{GroupId: 2, FieldIds: []int64{102}, MemorySize: 51_200_000},
					},
				},
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2022)
		require.NotNil(t, got)
		assert.Equal(t, int64(55_200_000), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(3), got.GetStats().GetInsertBinlogCount())
		assert.Equal(t, int64(4096), got.GetStats().GetStatsBinlogSize())
		assert.Equal(t, int64(1020), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(12_000), got.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, uint64(10), got.GetStats().GetTimestampFrom())
		assert.Equal(t, uint64(20), got.GetStats().GetTimestampTo())
		assert.Equal(t, []int64{12, 14, 16, 18, 20}, got.GetStats().GetTimestampQuantiles())
		assert.Equal(t, uint64(30), got.GetStats().GetDeltaTimestampFrom())
		assert.Equal(t, uint64(40), got.GetStats().GetDeltaTimestampTo())
		assert.Equal(t, int64(7500), got.GetStats().GetNullCounts()[102])
		require.Len(t, got.GetStats().GetLoadResource().GetColumnGroups(), 3, "recomputed worker LoadResource must include all 3 materialized groups")
		assert.Equal(t, int64(51_200_000), got.GetStats().GetLoadResource().GetColumnGroups()[2].GetMemorySize())
	})

	t.Run("authoritative preserved Stats beats worker compressed bytes and sanitizes malformed worker Stats", func(t *testing.T) {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2023, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: &datapb.Statistics{
				InsertBinlogSize:  120 << 20,
				StatsBinlogSize:   8192,
				DeleteNumRows:     500,
				DeltaBinlogCount:  2,
				DeltaBinlogSize:   16384,
				InsertBinlogCount: 2,
			},
		})
		mt, copyMeta, task, im := newHarness(seg)
		res := &datapb.CopySegmentResult{
			SegmentId:    2023,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2023", 2),
			Stats: &datapb.Statistics{
				InsertBinlogSize:  40 << 20,
				StatsBinlogSize:   2048,
				DeleteNumRows:     100,
				DeltaBinlogCount:  1,
				DeltaBinlogSize:   4096,
				InsertBinlogCount: 1,
				Formats:           []string{"parquet"},
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, res, task, copyMeta, mt, im, nil))
		got := mt.GetSegment(ctx, 2023)
		require.NotNil(t, got)
		assert.Equal(t, int64(120<<20), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(8192), got.GetStats().GetStatsBinlogSize())
		assert.Equal(t, int64(500), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(16384), got.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, []string{"parquet"}, got.GetStats().GetFormats())

		// Negative counters and invalid LoadResource from worker Stats are sanitized safely.
		segSanitize := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2024, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt2, copyMeta2, task2, im2 := newHarness(segSanitize)
		resBad := &datapb.CopySegmentResult{
			SegmentId:    2024,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2024", 2),
			Stats: &datapb.Statistics{
				InsertBinlogSize:   -100,
				StatsBinlogSize:    -50,
				DeltaBinlogSize:    -25,
				DeleteNumRows:      -10,
				InsertBinlogCount:  -1,
				DeltaBinlogCount:   -2,
				TimestampQuantiles: []int64{10, -5},
				NullCounts:         map[int64]int64{100: -1, 101: 10001},
				ValidElementCounts: map[int64]int64{101: -3},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 0, FieldIds: []int64{100}, MemorySize: 0}},
				},
			},
		}
		require.NoError(t, installCopySegmentResult(ctx, resBad, task2, copyMeta2, mt2, im2, nil))
		gotBad := mt2.GetSegment(ctx, 2024)
		require.NotNil(t, gotBad)
		// Sanitized workerStats becomes nil -> falls back cleanly to schema estimate (520 * 10,000).
		assert.Equal(t, int64(5_200_000), gotBad.GetStats().GetInsertBinlogSize())
		assert.Zero(t, gotBad.GetStats().GetDeleteNumRows())
		assert.Nil(t, gotBad.GetStats().GetLoadResource())
		assert.Empty(t, gotBad.GetStats().GetTimestampQuantiles())
		assert.Empty(t, gotBad.GetStats().GetNullCounts())
		assert.Empty(t, gotBad.GetStats().GetValidElementCounts())
	})
}

func TestAssembleInlineSnapshotIndexesAndStats(t *testing.T) {
	for _, tc := range []struct{ external, text, json bool }{
		{false, true, true},
		{true, true, true},
		{false, true, false},
		{true, true, false},
		{false, false, true},
		{true, false, true},
	} {
		t.Run(fmt.Sprintf("external=%t/text=%t/json=%t", tc.external, tc.text, tc.json), func(t *testing.T) {
			task, job := newAvroAssembleFixture(t.Context(), 1)
			job.External = tc.external
			data := job.SnapshotCache.data
			data.Indexes[0].IndexName = "snapshot_vec"
			data.Indexes[0].IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "AUTOINDEX"}}
			data.Layout = datapb.SnapshotLayout_SnapshotLayoutSelfContained
			base := "source/files/insert_log/100/10/1"
			cfg := &indexpb.StorageConfig{RootPath: "source/files", StorageType: "remote"}
			metadata := packed.CommittedManifestPath(base, 3, 517, "remote")
			seg := data.Segments[0]
			seg.ManifestPath = metadata
			data.StorageManifests = []*datapb.StorageV2SegmentManifest{{
				SegmentId: seg.GetSegmentId(), Manifest: metadata,
				SegmentMeta: &datapb.SnapshotSegmentMeta{
					TextIndexBuildIds:    map[int64]int64{101: 42},
					JsonKeyIndexBuildIds: map[int64]int64{102: 43},
				},
			}}
			seg.TextIndexFiles = map[int64]*datapb.TextIndexStats{101: {FieldID: 101, BuildID: 42}}
			seg.JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{102: {FieldID: 102, BuildID: 43}}
			if !tc.text {
				seg.TextIndexFiles = nil
				data.StorageManifests[0].SegmentMeta.TextIndexBuildIds = nil
			}
			if !tc.json {
				seg.JsonKeyIndexFiles = nil
				data.StorageManifests[0].SegmentMeta.JsonKeyIndexBuildIds = nil
			}
			defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
			if tc.external {
				job.SnapshotS3Location = "s3://foreign/source/snapshots/100/metadata/1.json"
				job.SnapshotCache.foreignConfig = &indexpb.StorageConfig{StorageType: "remote", BucketName: "foreign"}
				cfg = job.SnapshotCache.foreignConfig
				seg.ManifestPath = packed.CommittedManifestPath("s3://foreign/"+base, 3, 517, "remote")
			}
			var reads int
			defer mockey.Mock(packed.SubmitManifestSnapshotMeta).To(func(_ context.Context, _ *packed.ManifestIOContext, manifest string, actual *indexpb.StorageConfig, complete func(packed.ManifestSnapshotMeta, error)) error {
				reads++
				require.Equal(t, metadata, manifest)
				require.Same(t, cfg, actual)
				complete(packed.ManifestSnapshotMeta{
					Indexes: []packed.ManifestIndexInfo{
						{IndexID: 1001, FieldID: 100, IndexType: "FLAT", IndexName: "vec", BuildID: 41, IndexVersion: 1, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, Path: base + "/_index/41/1", IndexFileKeys: []string{"idx"}},
						{IndexID: 1002},
					},
					TextIndexStats: map[int64]*datapb.TextIndexStats{101: {FieldID: 101, BuildID: 12, Version: 3}},
					JSONKeyStats:   map[int64]*datapb.JsonKeyStats{102: {FieldID: 102, BuildID: 13, Version: 4}, 105: {BuildID: 999}},
				}, nil)
				return nil
			}).Build().UnPatch()
			next := int64(100)
			defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) {
				next++
				return next, nil
			}).Build().UnPatch()
			req, err := AssembleCopySegmentRequest(task, job)
			require.NoError(t, err)
			require.Equal(t, 1, reads)
			source := req.Sources[0]
			require.Len(t, source.IndexFiles, 1)
			require.Equal(t, "snapshot_vec", source.IndexFiles[0].IndexName)
			require.Equal(t, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}, source.IndexFiles[0].IndexParams)
			require.Equal(t, []string{base + "/_index/41/1/idx"}, source.IndexFiles[0].IndexFilePaths)
			wantBuildIDs := map[int64]int64{41: 101}
			if tc.text {
				require.EqualValues(t, 42, source.TextIndexFiles[101].BuildID)
				require.EqualValues(t, 3, source.TextIndexFiles[101].Version)
				require.Zero(t, seg.TextIndexFiles[101].Version, "the cached description is shared across dispatches")
				wantBuildIDs[42] = 102
			} else {
				require.Empty(t, source.TextIndexFiles)
			}
			if tc.json {
				require.EqualValues(t, 43, source.JsonKeyIndexFiles[102].BuildID)
				require.EqualValues(t, 4, source.JsonKeyIndexFiles[102].Version)
				require.Len(t, source.JsonKeyIndexFiles, 1)
				wantBuildIDs[43] = 101 + int64(len(wantBuildIDs))
			} else {
				require.Empty(t, source.JsonKeyIndexFiles)
			}
			require.Equal(t, wantBuildIDs, req.Targets[0].NewBuildIds)
		})
	}
}

func TestAssembleCopySegmentRequest_InvalidInlineIndex(t *testing.T) {
	index := packed.ManifestIndexInfo{
		IndexID: 1001, FieldID: 100, IndexName: "vec", IndexType: "FLAT", BuildID: 41, IndexVersion: 1,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		Path:                  "files/insert_log/100/10/1/_index/41/1", IndexFileKeys: []string{"idx"},
	}
	wrongField, duplicate, legacy := index, index, index
	wrongField.FieldID = 101
	duplicate.BuildID, duplicate.Path = 42, "files/insert_log/100/10/1/_index/42/1"
	legacy.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED
	legacy.Path = "files/index_files/41/1/10/1"
	for _, tc := range []struct {
		name    string
		entries []packed.ManifestIndexInfo
	}{
		{"field mismatch", []packed.ManifestIndexInfo{wrongField}},
		{"duplicate index", []packed.ManifestIndexInfo{index, duplicate}},
		{"build rooted", []packed.ManifestIndexInfo{legacy}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, job := newAvroAssembleFixture(t.Context(), 1)
			data := job.SnapshotCache.data
			data.StorageManifests = []*datapb.StorageV2SegmentManifest{{
				SegmentId: 1, Manifest: data.Segments[0].ManifestPath, SegmentMeta: &datapb.SnapshotSegmentMeta{ManifestHasIndex: true},
			}}
			defer mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{RootPath: "files"}).Build().UnPatch()
			meta.MockManifestIndexSubmissions(t)
			defer mockey.Mock(packed.GetManifestIndexInfosAsync).Return(tc.entries, nil).Build().UnPatch()

			req, err := AssembleCopySegmentRequest(task, job)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, "invalid index identity")
			require.Nil(t, req)
		})
	}
}

func TestAssembleCopySegmentRequest_PreservesCachedManifestStats(t *testing.T) {
	task, job := newAvroAssembleFixture(t.Context(), 1)
	data := job.SnapshotCache.data
	data.IndexFilesFromManifest = true
	data.StorageManifests = []*datapb.StorageV2SegmentManifest{{
		SegmentId: 1, Manifest: data.Segments[0].ManifestPath,
		SegmentMeta: &datapb.SnapshotSegmentMeta{
			ManifestHasIndex: true, TextIndexBuildIds: map[int64]int64{101: 42}, JsonKeyIndexBuildIds: map[int64]int64{102: 43},
		},
	}}
	data.Segments[0].TextIndexFiles = map[int64]*datapb.TextIndexStats{101: {BuildID: 42}}
	data.Segments[0].JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{102: {BuildID: 43}}
	data.ResolvedManifestStats = map[int64]packed.ManifestSnapshotMeta{1: {
		TextIndexStats: map[int64]*datapb.TextIndexStats{101: {BuildID: 12, Files: []string{"text"}}},
		JSONKeyStats:   map[int64]*datapb.JsonKeyStats{102: {BuildID: 13, Files: []string{"json"}}},
	}}
	defer mockey.Mock(meta.CreateStorageConfig).Return(nil).Build().UnPatch()
	next := int64(100)
	defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) {
		next++
		return next, nil
	}).Build().UnPatch()

	req, err := AssembleCopySegmentRequest(task, job)
	require.NoError(t, err)
	source, cached := req.Sources[0], data.ResolvedManifestStats[1]
	require.EqualValues(t, 42, source.TextIndexFiles[101].BuildID)
	require.EqualValues(t, 43, source.JsonKeyIndexFiles[102].BuildID)
	require.Equal(t, map[int64]int64{42: 101, 43: 102}, req.Targets[0].GetNewBuildIds())
	require.NotSame(t, cached.TextIndexStats[101], source.TextIndexFiles[101])
	require.NotSame(t, cached.JSONKeyStats[102], source.JsonKeyIndexFiles[102])
	require.EqualValues(t, 12, cached.TextIndexStats[101].BuildID)
	require.EqualValues(t, 13, cached.JSONKeyStats[102].BuildID)
}

func TestResolveSnapshotStatsMissingField(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source *datapb.CopySegmentSource
	}{
		{"text", &datapb.CopySegmentSource{TextIndexFiles: map[int64]*datapb.TextIndexStats{101: {BuildID: 42}}}},
		{"json", &datapb.CopySegmentSource{JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{102: {BuildID: 43}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, resolveSnapshotStats(tc.source, packed.ManifestSnapshotMeta{}), merr.ErrDataIntegrity)
		})
	}
}

func TestAssembleCopySegmentRequest_SummaryInlineV3SkipsManifestIndexFallback(t *testing.T) {
	for _, external := range []bool{false, true} {
		t.Run(fmt.Sprintf("external=%t", external), func(t *testing.T) {
			task, job := newAvroAssembleFixture(t.Context(), 1)
			job.External = external
			data := job.SnapshotCache.data
			data.Layout = datapb.SnapshotLayout_SnapshotLayoutSelfContained
			data.IndexFilesFromManifest = true
			base := "source/files/insert_log/100/10/1"
			cfg := &indexpb.StorageConfig{RootPath: "source/files", StorageType: "remote"}
			metadata := packed.CommittedManifestPath(base, 3, 517, "remote")
			seg := data.Segments[0]
			seg.ManifestPath = metadata
			seg.ManifestHasIndex = proto.Bool(true)
			seg.IndexFiles = nil
			data.StorageManifests = []*datapb.StorageV2SegmentManifest{{
				SegmentId:   seg.GetSegmentId(),
				Manifest:    metadata,
				SegmentMeta: &datapb.SnapshotSegmentMeta{ManifestHasIndex: true},
			}}
			defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
			if external {
				job.SnapshotS3Location = "s3://foreign/source/snapshots/100/metadata/1.json"
				job.SnapshotCache.foreignConfig = &indexpb.StorageConfig{StorageType: "remote", BucketName: "foreign"}
				seg.ManifestPath = packed.CommittedManifestPath("s3://foreign/"+base, 3, 517, "remote")
			}

			var manifestReads int
			defer mockey.Mock(packed.SubmitManifestIndexInfos).To(func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, func([]packed.ManifestIndexInfo, error)) error {
				manifestReads++
				return nil
			}).Build().UnPatch()
			defer mockey.Mock(packed.SubmitManifestSnapshotMeta).To(func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, func(packed.ManifestSnapshotMeta, error)) error {
				manifestReads++
				return nil
			}).Build().UnPatch()

			req, err := AssembleCopySegmentRequest(task, job)
			require.NoError(t, err)
			require.Zero(t, manifestReads, "IndexFilesFromManifest snapshots must not re-read manifests to resurrect uncaptured builds")
			require.Empty(t, req.Sources[0].IndexFiles)
		})
	}
}
