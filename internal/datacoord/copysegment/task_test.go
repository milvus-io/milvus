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
	"math"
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
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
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
			copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
			task.CopyMeta = copyMeta

			job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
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
		})
	}
}

func (s *CopySegmentTaskSuite) TestCreateTaskOnWorkerFailsUnsupportedExternalTask() {
	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
	task.CopyMeta = copyMeta

	job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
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
	s.Contains(updatedTask.GetReason(), "datanode does not support external copy segment tasks")
	updatedJob := copyMeta.GetJob(context.Background(), task.GetJobId())
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	s.Equal(updatedTask.GetReason(), updatedJob.GetReason())
}

func (s *CopySegmentTaskSuite) TestCreateTaskOnWorkerRetriesOtherErrors() {
	tests := []struct {
		name     string
		external bool
		err      error
	}{
		{
			name:     "external service not ready",
			external: true,
			err:      merr.WrapErrServiceNotReady("datanode", 10, "Initializing"),
		},
		{
			name:     "local unimplemented",
			external: false,
			err:      merr.Wrapf(merr.ErrServiceUnimplemented, "unsupported local task"),
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			task := CreateTestCopyTask(100, 2001).(*Task)
			task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
			copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
			task.CopyMeta = copyMeta

			job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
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
		copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
		// A parent job in Executing state must remain untouched by the retry.
		s.NoError(copyMeta.AddJob(context.Background(), newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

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
	newCopySegmentTaskTestMeta(s.T(), copyTask)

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
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
	s.NoError(copyMeta.AddJob(context.Background(), newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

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
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
	s.NoError(copyMeta.AddJob(context.Background(), newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting)))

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
	copyMeta, mt := newCopySegmentTaskTestMeta(s.T(), task)
	task.Meta = mt
	task.CopyMeta = copyMeta

	job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.External = true
	job.ExternalSpec = spec
	s.Require().NoError(copyMeta.AddJob(context.Background(), job))

	assembleErr := merr.WrapErrIoPermissionDenied("s3://bucket/snap", errors.New("403 ak="+ak+" sk="+sk))
	assembleMock := mockey.Mock(AssembleCopySegmentRequest).Return(nil, assembleErr).Build()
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
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
	task.CopyMeta = copyMeta
	job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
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
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)

	task.QueryTaskOnWorker(cluster)

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Equal("worker failed", updatedTask.GetReason())
}

func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_CompletedSyncsTask() {
	cluster := &copySegmentClusterMock{}
	defer mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(&datapb.QueryCopySegmentResponse{
		TaskID: 1001,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{
			{
				SegmentId:    2001,
				ImportedRows: 100,
				Binlogs:      makeTestCopySegmentBinlogs(),
				ManifestPath: "manifest-path",
			},
		},
	}, nil).Build().UnPatch()

	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := newCopySegmentTaskTestMeta(s.T(), task)
	err := m.AddSegment(context.Background(), newTestCopySegment(2001))
	s.NoError(err)

	task.QueryTaskOnWorker(cluster)

	segment := m.GetSegment(context.Background(), 2001)
	s.Equal(commonpb.SegmentState_Importing, segment.GetState())
	s.True(segment.GetIsImporting())
	s.Equal("manifest-path", segment.GetManifestPath())

	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, updatedTask.GetState())
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_CompletedUpdatesSegment() {
	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, m := newCopySegmentTaskTestMeta(s.T(), task)

	err := m.AddSegment(ctx, newTestCopySegment(2001))
	s.NoError(err)

	insertBinlogs := makeTestCopySegmentBinlogs()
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

	err = SyncCopySegmentTask(task, resp, copyMeta, m, index.IndexMetaFromTestMeta(m))
	s.NoError(err)

	segment := m.GetSegment(ctx, 2001)
	s.Equal(commonpb.SegmentState_Importing, segment.GetState())
	s.True(segment.GetIsImporting())
	s.Equal("manifest-path", segment.GetManifestPath())
	s.Equal(insertBinlogs, segment.GetBinlogs())

	updatedTask := copyMeta.GetTask(ctx, 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskCompleted, updatedTask.GetState())
	s.NotZero(updatedTask.(*Task).Task.Load().GetCompleteTs())
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_FailedResponseUpdatesTask() {
	ctx := context.Background()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)

	err := SyncCopySegmentTask(task, &datapb.QueryCopySegmentResponse{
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
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)

	err := SyncCopySegmentTask(task, &datapb.QueryCopySegmentResponse{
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
	copyMeta, m := newCopySegmentTaskTestMeta(s.T(), task)
	err := m.AddSegment(ctx, newTestCopySegment(2001))
	s.NoError(err)

	err = SyncCopySegmentTask(task, &datapb.QueryCopySegmentResponse{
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

func TestCopiedSegmentIndexType(t *testing.T) {
	for _, indexType := range []string{"HNSW_SQ", ""} {
		t.Run("index_type="+indexType, func(t *testing.T) {
			ctx := context.Background()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			im := index.CreateTestIndexMeta(t, 1, map[int64]*model.Index{
				300: {
					CollectionID: 1,
					FieldID:      101,
					IndexID:      300,
					IndexName:    "custom_vector",
					IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}},
				},
			}, catalog)
			m := &meta.Meta{IndexCatalog: im}
			result := &datapb.CopySegmentResult{
				SegmentId:    100,
				ImportedRows: 4096,
				IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
					5001: {
						FieldId:        101,
						IndexId:        200,
						BuildId:        5001,
						IndexName:      "custom_vector",
						IndexType:      indexType,
						IndexFilePaths: []string{"index.bin"},
					},
				},
			}
			require.NoError(t, syncVectorScalarIndexes(ctx, result, CreateTestCopyTask(1, 100), m, nil, im))
			restored, ok := im.GetIndexJob(5001)
			require.True(t, ok)
			assert.Equal(t, indexType, restored.IndexType)
			assert.Equal(t, int64(300), restored.IndexID)

			// Read the serialized metadata through the real catalog, as on restart.
			persisted, err := catalog.ListSegmentIndexes(ctx, 1)
			require.NoError(t, err)
			require.Len(t, persisted, 1)
			assert.Equal(t, indexType, persisted[0].IndexType)
		})
	}
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_EmptyResult() {
	result := &datapb.CopySegmentResult{
		SegmentId:  100,
		IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{},
	}
	task := CreateTestCopyTask(1, 100)
	err := syncVectorScalarIndexes(context.Background(), result, task, &meta.Meta{}, nil, index.IndexMetaFromTestMeta(&meta.Meta{}))
	s.NoError(err)
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_SingleIndex() {
	collectionID := int64(1)
	segmentID := int64(100)

	indexes := map[int64]*model.Index{
		300: {CollectionID: collectionID, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
	}
	im := index.CreateTestIndexMeta(s.T(), collectionID, indexes)
	m := &meta.Meta{IndexCatalog: im, Segments: meta.NewSegmentsInfo()}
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

	err := syncVectorScalarIndexes(context.Background(), result, task, m, nil, index.IndexMetaFromTestMeta(m))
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

	err := syncVectorScalarIndexes(context.Background(), result, task, m, nil, index.IndexMetaFromTestMeta(m))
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

	err := syncVectorScalarIndexes(context.Background(), result, task, m, nil, index.IndexMetaFromTestMeta(m))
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

	err := syncVectorScalarIndexes(context.Background(), result, task, m, nil, index.IndexMetaFromTestMeta(m))
	s.NoError(err)

	// Should not be added
	_, ok := im.SegmentBuildInfo.Get(5001)
	s.False(ok)
}

func (s *CopySegmentTaskSuite) TestSyncVectorScalarIndexes_AddSegmentIndexError() {
	collectionID := int64(1)
	segmentID := int64(100)

	errCatalog := catalogmocks.NewDataCoordCatalog(s.T())
	errCatalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).
		Return(errors.New("catalog error"))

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

	// Mock copyMeta for error path (UpdateTask and UpdateJobStateAndReleaseRef)
	copyCatalog := catalogmocks.NewDataCoordCatalog(s.T())
	copyCatalog.EXPECT().ListCopySegmentJobs(mock.Anything).Return(nil, nil)
	copyCatalog.EXPECT().ListCopySegmentTasks(mock.Anything).Return(nil, nil)
	copyCatalog.EXPECT().SaveCopySegmentTask(mock.Anything, mock.Anything).Return(nil).Maybe()
	copyCatalog.EXPECT().SaveCopySegmentJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	copyMeta, cmErr := NewCopySegmentMeta(context.TODO(), copyCatalog, nil, nil, nil, nil)
	s.NoError(cmErr)
	s.NoError(copyMeta.AddJob(context.TODO(), newTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting)))
	s.NoError(copyMeta.AddTask(context.TODO(), task))

	syncErr := syncVectorScalarIndexes(context.Background(), result, task, m, copyMeta, index.IndexMetaFromTestMeta(m))
	s.Error(syncErr)
	s.Contains(syncErr.Error(), "catalog error")
}

func TestSyncCopySegmentTask_PersistsCopyWithoutPublishing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		version  int64
		manifest string
	}{
		{"binlogs", 2, ""},
		{"empty manifest", 3, ""},
		{"copied manifest", 3, `{"ver":3,"base_path":"files/insert_log/100/10/102"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			task := CreateTestCopyTask(100, 102).(*Task)
			copies, mt := newCopySegmentTaskTestMeta(t, task)
			seg := newTestCopySegment(102)
			seg.StorageVersion = tc.version
			require.NoError(t, mt.AddSegment(ctx, seg))
			response := &datapb.QueryCopySegmentResponse{
				State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
				SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 102, ManifestPath: tc.manifest, Binlogs: makeTestCopySegmentBinlogs()}},
			}
			require.NoError(t, SyncCopySegmentTask(task, response, copies, mt, nil))
			segments, err := mt.Catalog.ListSegments(ctx, 100)
			require.NoError(t, err)
			require.Len(t, segments, 1)
			require.Equal(t, commonpb.SegmentState_Importing, segments[0].GetState())
			require.True(t, segments[0].GetIsImporting())
			require.Equal(t, tc.manifest, segments[0].GetManifestPath())
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copies.GetTask(ctx, task.GetTaskId()).GetState())
		})
	}
}

func TestSyncCopySegmentTask_CompletionWriteFailure(t *testing.T) {
	ctx := t.Context()
	task := CreateTestCopyTask(100, 102).(*Task)
	copies, mt := newCopySegmentTaskTestMeta(t, task)
	defer mockey.Mock((*kvdatacoord.Catalog).SaveCopySegmentTask).Return(merr.ErrServiceUnavailable).Build().UnPatch()
	err := SyncCopySegmentTask(task, &datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted}, copies, mt, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, copies.GetTask(ctx, task.GetTaskId()).GetState())
}

func TestSyncCopySegmentTask_StaleCompletion(t *testing.T) {
	for _, tc := range []struct {
		name string
		job  datapb.CopySegmentJobState
		task datapb.CopySegmentTaskState
	}{
		{"failed job", datapb.CopySegmentJobState_CopySegmentJobFailed, datapb.CopySegmentTaskState_CopySegmentTaskInProgress},
		{"completed job", datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.CopySegmentTaskState_CopySegmentTaskInProgress},
		{"failed task", datapb.CopySegmentJobState_CopySegmentJobExecuting, datapb.CopySegmentTaskState_CopySegmentTaskFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			task := CreateTestCopyTask(100, 102).(*Task)
			copies, mt := newCopySegmentTaskTestMeta(t, task)
			require.NoError(t, copies.UpdateJob(ctx, task.GetJobId(), UpdateCopyJobState(tc.job)))
			require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(tc.task)))
			require.NoError(t, SyncCopySegmentTask(task, &datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted}, copies, mt, nil))
			current := copies.GetTask(ctx, task.GetTaskId()).(*Task)
			require.Equal(t, tc.task, current.GetState())
			require.Zero(t, current.Task.Load().GetCompleteTs())
		})
	}
}

func TestSyncCopySegmentTask_StaleCompletionDoesNotMutateOrLeakIndex(t *testing.T) {
	t.Run("failed_job_and_dropped_segment", func(t *testing.T) {
		ctx := t.Context()
		task := CreateTestCopyTask(100, 102).(*Task)
		copies, mt := newCopySegmentTaskTestMeta(t, task)
		require.NoError(t, mt.AddSegment(ctx, newTestCopySegment(102)))

		im := index.CreateTestIndexMeta(t, 100, map[int64]*model.Index{
			300: {CollectionID: 100, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
		})
		mt.IndexCatalog = im

		require.NoError(t, copies.UpdateJob(ctx, task.GetJobId(), UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed)))
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(),
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
			UpdateCopyTaskReason("sibling failed")))
		(&Inspector{ctx: ctx, meta: mt}).ProcessFailed(task)
		require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 102).GetState())

		staleResp := &datapb.QueryCopySegmentResponse{
			State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{
				SegmentId:    102,
				ImportedRows: 100,
				Binlogs:      makeTestCopySegmentBinlogs(),
				ManifestPath: `{"ver":3,"base_path":"files/insert_log/100/10/102"}`,
				IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
					9001: {FieldId: 101, IndexId: 201, BuildId: 9001, IndexName: "vec_idx", IndexFilePaths: []string{"files/index_files/9001/index"}, IndexSize: 1024},
				},
				TextIndexInfos:    map[int64]*datapb.TextIndexStats{102: {FieldID: 102, BuildID: 9002, Version: 1, Files: []string{"text_idx"}}},
				JsonKeyIndexInfos: map[int64]*datapb.JsonKeyStats{103: {FieldID: 103, BuildID: 9003, Version: 1, Files: []string{"json_idx"}}},
			}},
		}
		require.NoError(t, SyncCopySegmentTask(task, staleResp, copies, mt, im))

		droppedSeg := mt.GetSegment(ctx, 102)
		require.Empty(t, droppedSeg.GetBinlogs())
		require.Empty(t, droppedSeg.GetManifestPath())
		require.Empty(t, droppedSeg.GetTextStatsLogs())
		require.Empty(t, droppedSeg.GetJsonKeyStats())
		_, leaked := im.SegmentBuildInfo.Get(9001)
		require.False(t, leaked)
	})

	t.Run("completed_job_after_segment_gc", func(t *testing.T) {
		ctx := t.Context()
		task := CreateTestCopyTask(100, 102).(*Task)
		copies, mt := newCopySegmentTaskTestMeta(t, task)
		require.NoError(t, mt.AddSegment(ctx, newTestCopySegment(102)))

		im := index.CreateTestIndexMeta(t, 100, map[int64]*model.Index{
			300: {CollectionID: 100, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
		})
		mt.IndexCatalog = im

		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
		require.NoError(t, copies.UpdateJob(ctx, task.GetJobId(), UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted)))
		require.NoError(t, mt.DropSegment(ctx, 102))

		staleResp := &datapb.QueryCopySegmentResponse{
			State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{
				SegmentId:    102,
				ImportedRows: 100,
				IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
					9011: {FieldId: 101, IndexId: 201, BuildId: 9011, IndexName: "vec_idx", IndexFilePaths: []string{"files/index_files/9011/index"}, IndexSize: 1024},
				},
				TextIndexInfos: map[int64]*datapb.TextIndexStats{102: {FieldID: 102, BuildID: 9012, Version: 1, Files: []string{"text_idx"}}},
			}},
		}
		require.NoError(t, SyncCopySegmentTask(task, staleResp, copies, mt, im))
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copies.GetTask(ctx, task.GetTaskId()).GetState())
		_, leaked := im.SegmentBuildInfo.Get(9011)
		require.False(t, leaked)
	})
	t.Run("after_job_and_task_gc_does_not_overwrite_published_segment", func(t *testing.T) {
		ctx := t.Context()
		task := CreateTestCopyTask(100, 102).(*Task)
		copies, mt := newCopySegmentTaskTestMeta(t, task)
		require.NoError(t, mt.AddSegment(ctx, newTestCopySegment(102)))

		im := index.CreateTestIndexMeta(t, 100, map[int64]*model.Index{
			300: {CollectionID: 100, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
		})
		mt.IndexCatalog = im

		// Publish segment 102 and advance its manifest + deltalogs after restore completes, then GC job & task.
		require.NoError(t, mt.UpdateSegmentsInfo(ctx,
			meta.UpdateStatusOperator(102, commonpb.SegmentState_Flushed),
			meta.UpdateIsImporting(102, false),
			meta.UpdateManifest(102, `{"ver":4,"base_path":"files/insert_log/100/10/102"}`),
			meta.UpdateBinlogsOperator(102, nil, nil, []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 99)}, nil)))
		require.NoError(t, copies.RemoveTask(ctx, task.GetTaskId()))
		require.NoError(t, copies.RemoveJob(ctx, task.GetJobId()))

		staleResp := &datapb.QueryCopySegmentResponse{
			State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{
				SegmentId:    102,
				ImportedRows: 100,
				ManifestPath: `{"ver":3,"base_path":"files/insert_log/100/10/102"}`,
				IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
					9021: {FieldId: 101, IndexId: 201, BuildId: 9021, IndexName: "vec_idx", IndexFilePaths: []string{"files/index_files/9021/index"}, IndexSize: 1024},
				},
			}},
		}
		require.NoError(t, SyncCopySegmentTask(task, staleResp, copies, mt, im))
		live := mt.GetSegment(ctx, 102)
		require.Equal(t, `{"ver":4,"base_path":"files/insert_log/100/10/102"}`, live.GetManifestPath())
		require.Len(t, live.GetDeltalogs(), 1)
		_, leaked := im.SegmentBuildInfo.Get(9021)
		require.False(t, leaked)
	})

	t.Run("concurrent_failure_before_index_sync_does_not_leak", func(t *testing.T) {
		ctx := t.Context()
		task := CreateTestCopyTask(100, 102).(*Task)
		copies, mt := newCopySegmentTaskTestMeta(t, task)
		require.NoError(t, mt.AddSegment(ctx, newTestCopySegment(102)))

		im := index.CreateTestIndexMeta(t, 100, map[int64]*model.Index{
			300: {CollectionID: 100, FieldID: 101, IndexID: 300, IndexName: "vec_idx"},
		})
		mt.IndexCatalog = im

		// Simulate a concurrent sibling failure + Inspector drop right after UpdateSegmentsInfo returns.
		var origUpdate func(*meta.Meta, context.Context, ...meta.UpdateOperator) error
		injected := false
		defer mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Origin(&origUpdate).To(func(m *meta.Meta, callCtx context.Context, ops ...meta.UpdateOperator) error {
			err := origUpdate(m, callCtx, ops...)
			if !injected && err == nil {
				injected = true
				require.NoError(t, copies.UpdateJob(callCtx, task.GetJobId(), UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed)))
				require.NoError(t, copies.UpdateTask(callCtx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed), UpdateCopyTaskReason("sibling failed")))
				(&Inspector{ctx: callCtx, meta: m}).ProcessFailed(task)
			}
			return err
		}).Build().UnPatch()

		resp := &datapb.QueryCopySegmentResponse{
			State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{
				SegmentId:    102,
				ImportedRows: 100,
				IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
					9031: {FieldId: 101, IndexId: 201, BuildId: 9031, IndexName: "vec_idx", IndexFilePaths: []string{"files/index_files/9031/index"}, IndexSize: 1024},
				},
			}},
		}
		require.NoError(t, SyncCopySegmentTask(task, resp, copies, mt, im))
		require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 102).GetState())
		_, leaked := im.SegmentBuildInfo.Get(9031)
		require.False(t, leaked)
	})

	t.Run("query_task_on_worker_does_not_overwrite_terminal_task_reason", func(t *testing.T) {
		ctx := t.Context()
		task := CreateTestCopyTask(100, 102).(*Task)
		copies, mt := newCopySegmentTaskTestMeta(t, task)
		require.NoError(t, mt.AddSegment(ctx, newTestCopySegment(102)))
		task.CopyMeta = copies
		task.Meta = mt

		// Fail job & task with "sibling OOM" while QueryTaskOnWorker sees an error from SyncCopySegmentTask.
		require.NoError(t, copies.UpdateJob(ctx, task.GetJobId(), UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed), UpdateCopyJobReason("sibling OOM")))
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed), UpdateCopyTaskReason("sibling OOM")))

		cluster := &copySegmentClusterMock{}
		defer mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(&datapb.QueryCopySegmentResponse{
			TaskID: task.GetTaskId(),
			State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		}, nil).Build().UnPatch()
		defer mockey.Mock(SyncCopySegmentTask).Return(errors.New("stale sync error")).Build().UnPatch()

		task.QueryTaskOnWorker(cluster)
		require.Equal(t, "sibling OOM", copies.GetTask(ctx, task.GetTaskId()).GetReason())
	})
}

func (s *CopySegmentTaskSuite) TestSyncCopySegmentTask_PreservesImportingFlagOnFailure() {
	collectionID := int64(1)
	segmentID := int64(103)

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("alter failed")).Once()
	catalog.EXPECT().ListCopySegmentJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCopySegmentTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().SaveCopySegmentTask(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveCopySegmentJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	mt := &meta.Meta{Ctx: context.Background(), Catalog: catalog, Segments: meta.NewSegmentsInfo()}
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
	s.Require().NoError(copyMeta.AddJob(context.Background(), newTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting)))
	s.Require().NoError(copyMeta.AddTask(context.Background(), task))

	err = SyncCopySegmentTask(task, result, copyMeta, mt, nil)
	s.Require().Error(err)
	updated := mt.GetSegment(context.Background(), segmentID)
	s.Require().NotNil(updated)
	s.Equal(commonpb.SegmentState_Importing, updated.GetState())
	s.True(updated.GetIsImporting())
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

// TestQueryTaskOnWorker_WorkerLossDoesNotResetWhenJobTerminal is the regression
// test for the review nit on the worker-loss reset path: the reset must be
// conditional on the parent job still being active. A confirmed-loss response
// can land long after the query was issued, by which time another task may have
// failed the job. Reviving this task to Pending would let the scheduler issue
// one more dispatch for an already-dead job before checkFailedJob converges it
// back to Failed.
func (s *CopySegmentTaskSuite) TestQueryTaskOnWorker_WorkerLossDoesNotResetWhenJobTerminal() {
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCopySegment(mock.Anything, mock.Anything).Return(
		nil,
		merr.WrapErrNodeNotFound(10),
	)

	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().NodeId = 10
	copyMeta, _ := newCopySegmentTaskTestMeta(s.T(), task)
	// Parent job already failed (fail-fast triggered by a sibling task).
	s.NoError(copyMeta.AddJob(context.Background(),
		newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobFailed)))

	task.QueryTaskOnWorker(cluster)

	// The task must stay InProgress on its original node: not revived to
	// Pending, so the scheduler cannot re-dispatch it. checkFailedJob will
	// converge it to Failed on the next round.
	updatedTask := copyMeta.GetTask(context.Background(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, updatedTask.GetState())
	s.EqualValues(10, updatedTask.GetNodeId())
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed,
		copyMeta.GetJob(context.Background(), 100).GetState())
}

func TestSyncCopySegmentTaskPreservesV3Stats(t *testing.T) {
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

	newHarness := func(seg *meta.SegmentInfo, collSchema *schemapb.CollectionSchema) (*meta.Meta, CopySegmentMeta, CopySegmentTask, *index.IndexMeta) {
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
		mt := &meta.Meta{
			Ctx:         ctx,
			Catalog:     catalog,
			Segments:    meta.NewSegmentsInfo(),
			Collections: typeutil.NewConcurrentMap[typeutil.UniqueID, *meta.CollectionInfo](),
		}
		if collSchema != nil {
			mt.AddCollection(&meta.CollectionInfo{ID: seg.GetCollectionID(), Schema: collSchema})
		}
		require.NoError(t, mt.AddSegment(ctx, seg))
		copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
		require.NoError(t, err)
		job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.CollectionId = seg.GetCollectionID()
		require.NoError(t, copyMeta.AddJob(ctx, job))
		task := CreateTestCopyTask(seg.GetCollectionID(), seg.GetID()).(*Task)
		require.NoError(t, copyMeta.AddTask(ctx, task))
		im := index.CreateTestIndexMeta(t, seg.GetCollectionID(), nil, catalog)
		return mt, copyMeta, task, im
	}

	syncOne := func(t *testing.T, mt *meta.Meta, copyMeta CopySegmentMeta, task CopySegmentTask, im *index.IndexMeta, res *datapb.CopySegmentResult) {
		t.Helper()
		resp := &datapb.QueryCopySegmentResponse{
			State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{res},
		}
		require.NoError(t, SyncCopySegmentTask(task, resp, copyMeta, mt, im))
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
		mt, copyMeta, task, im := newHarness(seg, schema)
		syncOne(t, mt, copyMeta, task, im, &datapb.CopySegmentResult{
			SegmentId:    2001,
			ImportedRows: 100000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2001", 2),
		})
		got := mt.GetSegment(ctx, 2001)
		require.NotNil(t, got)
		assert.Equal(t, commonpb.SegmentState_Importing, got.GetState())
		assert.True(t, got.GetIsImporting())
		assert.True(t, proto.Equal(expectedStats, got.GetStats()))
		assert.Equal(t, int64((512<<20)+(4<<20)+(1<<20)), got.GetSegmentSize())
	})

	t.Run("legacy 3.07 restarted snapshot recovers exact physical stats from worker manifest copy", func(t *testing.T) {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2020, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg, schema)
		syncOne(t, mt, copyMeta, task, im, &datapb.CopySegmentResult{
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
		})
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

		// Legacy cross-cluster V3 L0 segment with empty Deltalogs recovers exact deletes from worker Stats.
		l0Seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2021, CollectionID: 1, PartitionID: -1, InsertChannel: "ch1",
			NumOfRows: 0, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV3,
		})
		mtL0, copyMetaL0, taskL0, imL0 := newHarness(l0Seg, schema)
		syncOne(t, mtL0, copyMetaL0, taskL0, imL0, &datapb.CopySegmentResult{
			SegmentId:    2021,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/-1/2021", 2),
			Stats: &datapb.Statistics{
				DeleteNumRows:    5000,
				DeltaBinlogCount: 3,
				DeltaBinlogSize:  65536,
			},
		})
		gotL0 := mtL0.GetSegment(ctx, 2021)
		require.NotNil(t, gotL0)
		assert.Equal(t, int64(0), gotL0.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(5000), gotL0.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(3), gotL0.GetStats().GetDeltaBinlogCount())
		assert.Equal(t, int64(65536), gotL0.GetStats().GetDeltaBinlogSize())
	})

	t.Run("legacy Spark-backfilled snapshot trusts recomputed worker Stats over stale PB binlogs", func(t *testing.T) {
		const numRows = int64(100_000)
		evolvedSchema := &schemapb.CollectionSchema{
			Name: "v3_nullable_backfill_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 101, Name: "vec8", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
				},
				{
					FieldID: 102, Name: "vec128", DataType: schemapb.DataType_FloatVector, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				},
			},
		}
		originalPB := []*datapb.FieldBinlog{
			{FieldID: 0, ChildFields: []int64{0, 1, 100}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: numRows, TimestampFrom: 100, TimestampTo: 200, MemorySize: 800_000}}},
			{FieldID: 101, ChildFields: []int64{101}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: numRows, TimestampFrom: 100, TimestampTo: 200, MemorySize: 3_200_000}}},
		}

		// Case 1: Unmaterialized nullable 128D vector — worker scanned manifest (2 groups, 4 MB).
		segUnmat := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2025, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: numRows, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt1, copyMeta1, task1, im1 := newHarness(segUnmat, evolvedSchema)
		syncOne(t, mt1, copyMeta1, task1, im1, &datapb.CopySegmentResult{
			SegmentId:    2025,
			ImportedRows: numRows,
			Binlogs:      originalPB,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2025", 2),
			Stats: &datapb.Statistics{
				InsertBinlogSize:   4_000_000,
				InsertBinlogCount:  2,
				TimestampFrom:      100,
				TimestampTo:        200,
				TimestampQuantiles: []int64{120, 140, 160, 180, 200},
				NullCounts:         map[int64]int64{100: 0, 101: 0},
				Formats:            []string{"parquet"},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 800_000},
						{GroupId: 1, FieldIds: []int64{101}, MemorySize: 3_200_000},
					},
				},
			},
		})
		gotUnmat := mt1.GetSegment(ctx, 2025)
		require.NotNil(t, gotUnmat)
		assert.Equal(t, int64(4_000_000), gotUnmat.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(2), gotUnmat.GetStats().GetInsertBinlogCount())
		require.Len(t, gotUnmat.GetStats().GetLoadResource().GetColumnGroups(), 2)
		assert.Equal(t, uint64(100), gotUnmat.GetStats().GetTimestampFrom())
		assert.Equal(t, uint64(200), gotUnmat.GetStats().GetTimestampTo())

		// Case 2: Spark-backfilled nullable 128D vector (manifest has 3rd group [102] totaling 55 MB,
		// while legacy PB binlogs still list only the original 2 groups totaling 4 MB).
		segBackfilled := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2026, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: numRows, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt2, copyMeta2, task2, im2 := newHarness(segBackfilled, evolvedSchema)
		syncOne(t, mt2, copyMeta2, task2, im2, &datapb.CopySegmentResult{
			SegmentId:    2026,
			ImportedRows: numRows,
			Binlogs:      originalPB,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2026", 3),
			Stats: &datapb.Statistics{
				InsertBinlogSize:   55_200_000,
				InsertBinlogCount:  3,
				StatsBinlogSize:    4096,
				TimestampFrom:      100,
				TimestampTo:        200,
				TimestampQuantiles: []int64{120, 140, 160, 180, 200},
				NullCounts:         map[int64]int64{100: 0, 101: 0, 102: 7500},
				Formats:            []string{"parquet"},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 800_000},
						{GroupId: 1, FieldIds: []int64{101}, MemorySize: 3_200_000},
						{GroupId: 2, FieldIds: []int64{102}, MemorySize: 51_200_000},
					},
				},
			},
		})
		gotBackfilled := mt2.GetSegment(ctx, 2026)
		require.NotNil(t, gotBackfilled)
		assert.Equal(t, int64(55_200_000), gotBackfilled.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(3), gotBackfilled.GetStats().GetInsertBinlogCount())
		assert.Equal(t, int64(4096), gotBackfilled.GetStats().GetStatsBinlogSize())
		assert.Equal(t, int64(7500), gotBackfilled.GetStats().GetNullCounts()[102])
		require.Len(t, gotBackfilled.GetStats().GetLoadResource().GetColumnGroups(), 3)
		assert.Equal(t, []int64{102}, gotBackfilled.GetStats().GetLoadResource().GetColumnGroups()[2].GetFieldIds())
		assert.Equal(t, int64(51_200_000), gotBackfilled.GetStats().GetLoadResource().GetColumnGroups()[2].GetMemorySize())
		assert.Equal(t, uint64(100), gotBackfilled.GetStats().GetTimestampFrom())
		assert.Equal(t, uint64(200), gotBackfilled.GetStats().GetTimestampTo())
	})

	t.Run("rolling upgrade fallback, overflow capping, and malformed worker Stats sanitization", func(t *testing.T) {
		segFallback := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2023, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(segFallback, schema)
		syncOne(t, mt, copyMeta, task, im, &datapb.CopySegmentResult{
			SegmentId:    2023,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2023", 1),
			Stats: &datapb.Statistics{
				InsertBinlogSize:   -100,
				DeleteNumRows:      -10,
				TimestampQuantiles: []int64{10, -5},
				NullCounts:         map[int64]int64{100: -1, 101: 10001},
				ValidElementCounts: map[int64]int64{101: -3},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 0, FieldIds: []int64{100}, MemorySize: 0}},
				},
			},
		})
		got := mt.GetSegment(ctx, 2023)
		require.NotNil(t, got)
		assert.Equal(t, int64(5_200_000), got.GetStats().GetInsertBinlogSize())
		assert.Zero(t, got.GetStats().GetDeleteNumRows())
		assert.Nil(t, got.GetStats().GetLoadResource())
		assert.Empty(t, got.GetStats().GetTimestampQuantiles())
		assert.Empty(t, got.GetStats().GetNullCounts())
		assert.Empty(t, got.GetStats().GetValidElementCounts())

		segOverflow := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2024, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: &datapb.Statistics{
				StatsBinlogSize: math.MaxInt64 - 1000,
				DeltaBinlogSize: 500,
			},
		})
		mt2, copyMeta2, task2, im2 := newHarness(segOverflow, schema)
		syncOne(t, mt2, copyMeta2, task2, im2, &datapb.CopySegmentResult{
			SegmentId:    2024,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2024", 2),
		})
		got2 := mt2.GetSegment(ctx, 2024)
		require.NotNil(t, got2)
		assert.Equal(t, int64(500), got2.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(math.MaxInt64), got2.GetSegmentSize())
	})

	t.Run("rolling upgrade older DataNode preserves full-row Avro binlog metadata", func(t *testing.T) {
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2027, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg, schema)
		// Round-trip through the legacy Avro FieldBinlog codec (which omits
		// FieldNullCounts) to mirror what an older DataNode actually returns
		// when restoring a legacy V3 snapshot.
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
		syncOne(t, mt, copyMeta, task, im, &datapb.CopySegmentResult{
			SegmentId:    2027,
			ImportedRows: 10000,
			Binlogs:      avroRoundTripped,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2027", 2),
		})
		got := mt.GetSegment(ctx, 2027)
		require.NotNil(t, got)
		assert.Equal(t, map[int64]int64{0: 0, 1: 0, 100: 0, 101: 0}, got.GetStats().GetNullCounts())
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
			ID: 2028, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		})
		mt, copyMeta, task, im := newHarness(seg, schema)
		syncOne(t, mt, copyMeta, task, im, &datapb.CopySegmentResult{
			SegmentId:    2028,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2028", 3),
			// Raw PB Deltalogs sum to 170 rows / 3 files (including manifest duplicate
			// and pathless summary), while worker Stats already deduplicated to 120 / 2.
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{
					{LogID: 1, EntriesNum: 100, MemorySize: 1024, TimestampFrom: 500, TimestampTo: 600},
					{LogID: 2, EntriesNum: 20, MemorySize: 512, TimestampFrom: 300, TimestampTo: 900},
					{LogID: 3, EntriesNum: 50, MemorySize: 256, TimestampFrom: 100, TimestampTo: 1000},
				},
			}},
			// PB-only Bloom/BM25 stats supplements when manifest.StatsBlobSize == 0.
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
		})
		got := mt.GetSegment(ctx, 2028)
		require.NotNil(t, got)
		assert.Equal(t, int64(120), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(2), got.GetStats().GetDeltaBinlogCount())
		assert.Equal(t, int64(1536), got.GetStats().GetDeltaBinlogSize())
		assert.Equal(t, uint64(300), got.GetStats().GetDeltaTimestampFrom())
		assert.Equal(t, uint64(900), got.GetStats().GetDeltaTimestampTo())
		assert.Equal(t, int64(6144), got.GetStats().GetStatsBinlogSize())
	})

	t.Run("incomplete schema-materialization Stats replaced by recomputed worker Stats", func(t *testing.T) {
		// In-place schema materialization on a legacy pre-Stats segment produces
		// a positive InsertBinlogSize for only the new column (102) without PK (100)
		// in NullCounts, timestamps, or LoadResource.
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
			ID: 2029, CollectionID: 1, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: 10000, State: commonpb.SegmentState_Importing, IsImporting: true,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: partialStats,
		})
		mt, copyMeta, task, im := newHarness(seg, evolvedSchema)
		syncOne(t, mt, copyMeta, task, im, &datapb.CopySegmentResult{
			SegmentId:    2029,
			ImportedRows: 10000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/2029", 4),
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
		})
		got := mt.GetSegment(ctx, 2029)
		require.NotNil(t, got)
		assert.Equal(t, int64(5_280_000), got.GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(3), got.GetStats().GetInsertBinlogCount())
		assert.Equal(t, map[int64]int64{0: 0, 1: 0, 100: 0, 101: 0, 102: 50}, got.GetStats().GetNullCounts())
		assert.Equal(t, uint64(100), got.GetStats().GetTimestampFrom())
		assert.Equal(t, uint64(200), got.GetStats().GetTimestampTo())
		require.Len(t, got.GetStats().GetLoadResource().GetColumnGroups(), 3)
		// Preserved delta counters remain intact.
		assert.Equal(t, int64(15), got.GetStats().GetDeleteNumRows())
		assert.Equal(t, int64(512), got.GetStats().GetDeltaBinlogSize())
		assert.False(t, isIncompleteInsertStats(got.GetStats(), evolvedSchema))
	})
}

func TestAssembleCopySegmentRequestPluginContext(t *testing.T) {
	t.Cleanup(hookutil.SetTestCipher(nil))
	hookutil.InitTestCipher()
	srcSchema := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}}
	targetSchema := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "19"}}}
	segment := &datapb.SegmentDescription{SegmentId: 1, StorageVersion: storage.StorageV3, ManifestPath: "manifest"}
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{CollectionId: 23},
		SnapshotCache: &CopySegmentSnapshotCache{data: &snapshotstorage.SnapshotData{
			Collection: &datapb.CollectionDescription{Schema: srcSchema},
			Segments:   []*datapb.SegmentDescription{segment},
		}},
	}
	task := CreateTestCopyTask(23, 2).(*Task)
	task.Meta = &meta.Meta{Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo]()}
	task.Meta.Collections.Insert(23, &meta.CollectionInfo{Schema: targetSchema})

	for _, tc := range []struct {
		name        string
		omitSource  bool
		targetProps []*commonpb.KeyValuePair
		stats       *datapb.Statistics
		wantSchema  *schemapb.CollectionSchema
		expectedEZ  int64
	}{
		{"target zone with source schema", false, targetSchema.GetProperties(), nil, srcSchema, 19},
		{"source zone fallback", false, nil, nil, srcSchema, 17},
		{"target schema fallback when source schema absent", true, targetSchema.GetProperties(), nil, targetSchema, 19},
		{"authoritative stats", false, nil, &datapb.Statistics{InsertBinlogSize: 32}, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.omitSource {
				job.SnapshotCache.data.Collection = nil
			} else {
				job.SnapshotCache.data.Collection = &datapb.CollectionDescription{Schema: srcSchema}
			}
			targetSchema.Properties = tc.targetProps
			segment.Stats = tc.stats
			req, err := AssembleCopySegmentRequest(task, job)
			require.NoError(t, err)
			require.Equal(t, tc.stats == nil, req.GetSources()[0].GetRecomputeStats())
			if tc.expectedEZ == 0 {
				require.Empty(t, req.GetPluginContext())
				return
			}
			require.Same(t, tc.wantSchema, req.GetSchema())
			key, err := hookutil.GetCPluginContext(req.GetPluginContext(), 23)
			require.NoError(t, err)
			require.Equal(t, tc.expectedEZ, key.GetEncryptionZoneId())
			require.NotEmpty(t, key.GetEncryptionKey())
		})
	}
	job.SnapshotCache.data.Collection = &datapb.CollectionDescription{Schema: srcSchema}
	segment.Stats = nil
	t.Cleanup(hookutil.SetTestCipher(nil))
	req, err := AssembleCopySegmentRequest(task, job)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, req)
}
