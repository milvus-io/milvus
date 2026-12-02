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
	"math"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	task2 "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

type ImportInspectorSuite struct {
	suite.Suite

	collectionID int64

	catalog    *mocks.DataCoordCatalog
	alloc      *allocator.MockAllocator
	meta       *meta.Meta
	importMeta ImportMeta
	inspector  *Inspector
}

func (s *ImportInspectorSuite) SetupTest() {
	var err error

	s.collectionID = 1

	s.catalog = mocks.NewDataCoordCatalog(s.T())
	s.catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	s.catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	s.catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	s.catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	s.catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	s.alloc = allocator.NewMockAllocator(s.T())
	brk := broker.NewMockBroker(s.T())
	s.meta, err = meta.NewMeta(context.TODO(), s.catalog, nil, metacache.NewMetaStore(s.catalog), brk, meta.NoDomainMetas)
	s.NoError(err)
	s.meta.AddCollection(&meta.CollectionInfo{
		ID:     s.collectionID,
		Schema: meta.NewTestSchema(),
	})
	s.importMeta, err = NewImportMeta(context.TODO(), s.catalog, s.alloc, s.meta)
	s.NoError(err)
	scheduler := task2.NewMockGlobalScheduler(s.T())
	s.inspector = NewImportInspector(context.TODO(), s.meta, s.importMeta, scheduler, nil).(*Inspector)
}

func (s *ImportInspectorSuite) TestProcessPreImport() {
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil)

	taskProto := &datapb.PreImportTask{
		JobID:        0,
		TaskID:       1,
		CollectionID: s.collectionID,
		State:        datapb.ImportTaskStateV2_Pending,
	}

	var task ImportTask = &PreImportTask{
		ImportMeta: s.importMeta,
		Tr:         timerecord.NewTimeRecorder("preimport task"),
	}
	task.(*PreImportTask).Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), task)
	s.NoError(err)
	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: s.collectionID,
			TimeoutTs:    math.MaxUint64,
			Schema:       &schemapb.CollectionSchema{},
		},
		Tr: timerecord.NewTimeRecorder("import job"),
	}
	err = s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// pending -> inProgress
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreatePreImport(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.inspector.scheduler.(*task2.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Run(func(task task2.Task) {
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
	})
	s.inspector.inspect()
	task = s.importMeta.GetTask(context.TODO(), task.GetTaskID())
	s.Equal(datapb.ImportTaskStateV2_InProgress, task.GetState())

	// inProgress -> completed
	cluster.EXPECT().QueryPreImport(mock.Anything, mock.Anything).Return(&datapb.QueryPreImportResponse{
		State: datapb.ImportTaskStateV2_Completed,
	}, nil)
	task.QueryTaskOnWorker(cluster)
	task = s.importMeta.GetTask(context.TODO(), task.GetTaskID())
	s.Equal(datapb.ImportTaskStateV2_Completed, task.GetState())
}

func (s *ImportInspectorSuite) TestProcessImport() {
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

	taskProto := &datapb.ImportTaskV2{
		JobID:        0,
		TaskID:       1,
		CollectionID: s.collectionID,
		State:        datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{
			{
				HashedStats: map[string]*datapb.PartitionImportStats{
					"channel1": {
						PartitionRows: map[int64]int64{
							int64(2): 100,
						},
						PartitionDataSize: map[int64]int64{
							int64(2): 100,
						},
					},
				},
			},
		},
	}

	var task ImportTask = &Task{
		alloc:      s.alloc,
		meta:       s.meta,
		ImportMeta: s.importMeta,
		Tr:         timerecord.NewTimeRecorder("import task"),
	}
	task.(*Task).Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), task)
	s.NoError(err)
	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: s.collectionID,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"channel1"},
			Schema:       &schemapb.CollectionSchema{},
			TimeoutTs:    math.MaxUint64,
		},
		Tr: timerecord.NewTimeRecorder("import job"),
	}
	err = s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// pending -> inProgress
	const nodeID = 10
	s.alloc.EXPECT().AllocN(mock.Anything).Return(100, 200, nil)
	s.alloc.EXPECT().AllocTimestamp(mock.Anything).Return(300, nil)
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreateImport(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.inspector.scheduler.(*task2.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Run(func(task task2.Task) {
		task.CreateTaskOnWorker(nodeID, cluster, task.GetTaskResource())
	})
	s.inspector.inspect()
	task = s.importMeta.GetTask(context.TODO(), task.GetTaskID())
	s.Equal(datapb.ImportTaskStateV2_InProgress, task.GetState())

	// inProgress -> completed
	cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
		State: datapb.ImportTaskStateV2_Completed,
	}, nil)
	task.QueryTaskOnWorker(cluster)
	task = s.importMeta.GetTask(context.TODO(), task.GetTaskID())
	s.Equal(datapb.ImportTaskStateV2_Completed, task.GetState())
}

func (s *ImportInspectorSuite) TestProcessFailed() {
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

	taskProto := &datapb.ImportTaskV2{
		JobID:            0,
		TaskID:           1,
		CollectionID:     s.collectionID,
		NodeID:           6,
		SegmentIDs:       []int64{2, 3},
		SortedSegmentIDs: []int64{4, 5},
		State:            datapb.ImportTaskStateV2_Failed,
	}

	var task ImportTask = &Task{
		Tr: timerecord.NewTimeRecorder("import task"),
	}
	task.(*Task).Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), task)
	s.NoError(err)
	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: s.collectionID,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"channel1"},
			Schema:       &schemapb.CollectionSchema{},
			TimeoutTs:    math.MaxUint64,
		},
		Tr: timerecord.NewTimeRecorder("import job"),
	}
	err = s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	s.catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	for _, id := range task.(*Task).GetSegmentIDs() {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: id, State: commonpb.SegmentState_Importing, IsImporting: true},
		}
		err = s.meta.AddSegment(context.Background(), segment)
		s.NoError(err)
	}
	for _, id := range task.(*Task).GetSegmentIDs() {
		segment := s.meta.GetSegment(context.TODO(), id)
		s.NotNil(segment)
	}

	s.catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil)
	s.inspector.inspect()
	for _, id := range task.(*Task).GetSegmentIDs() {
		segment := s.meta.GetSegment(context.TODO(), id)
		s.Equal(commonpb.SegmentState_Dropped, segment.GetState())
	}
	task = s.importMeta.GetTask(context.TODO(), task.GetTaskID())
	s.Equal(datapb.ImportTaskStateV2_Failed, task.GetState())
	s.Equal(0, len(task.(*Task).GetSegmentIDs()))
}

func (s *ImportInspectorSuite) TestReloadFromMeta() {
	// Test case 1: No jobs and tasks
	s.catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	s.catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	s.catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	s.inspector.Reload()

	// Test case 2: Jobs with in-progress tasks
	jobProto := &datapb.ImportJob{
		JobID:        1,
		CollectionID: s.collectionID,
		TimeoutTs:    math.MaxUint64,
		Schema:       &schemapb.CollectionSchema{},
	}
	job := &Job{
		ImportJob: jobProto,
		Tr:        timerecord.NewTimeRecorder("import job"),
	}
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	err := s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Add an in-progress pre-import task
	inprogressPreImportTask := &PreImportTask{
		ImportMeta: s.importMeta,
		Tr:         timerecord.NewTimeRecorder("preimport task"),
	}
	inprogressPreImportTask.Task.Store(&datapb.PreImportTask{
		JobID:        1,
		TaskID:       1,
		CollectionID: s.collectionID,
		State:        datapb.ImportTaskStateV2_InProgress,
	})
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil)
	err = s.importMeta.AddTask(context.TODO(), inprogressPreImportTask)
	s.NoError(err)

	// Add an in-progress import task
	inprogressImportTask := &Task{
		ImportMeta: s.importMeta,
		Tr:         timerecord.NewTimeRecorder("import task"),
	}
	inprogressImportTask.Task.Store(&datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       2,
		CollectionID: s.collectionID,
		State:        datapb.ImportTaskStateV2_InProgress,
	})
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
	err = s.importMeta.AddTask(context.TODO(), inprogressImportTask)
	s.NoError(err)

	// Add an pending import task
	pendingImportTask := &Task{
		ImportMeta: s.importMeta,
		Tr:         timerecord.NewTimeRecorder("import task"),
	}
	pendingImportTask.Task.Store(&datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       3,
		CollectionID: s.collectionID,
		State:        datapb.ImportTaskStateV2_Pending,
	})
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
	_ = s.importMeta.AddTask(context.TODO(), pendingImportTask)

	// Mock scheduler expectations
	s.inspector.scheduler.(*task2.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Times(2)
	s.inspector.Reload()
}

func (s *ImportInspectorSuite) TestIgnoreOrphanTasks() {
	newTask := func(taskID int64, state datapb.ImportTaskStateV2, segmentIDs ...int64) ImportTask {
		task := &Task{
			ImportMeta: s.importMeta,
			Tr:         timerecord.NewTimeRecorder("import task"),
		}
		task.Task.Store(&datapb.ImportTaskV2{
			JobID:        100,
			TaskID:       taskID,
			CollectionID: s.collectionID,
			State:        state,
			SegmentIDs:   segmentIDs,
		})
		return task
	}

	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil).Times(3)
	s.NoError(s.importMeta.AddTask(context.TODO(), newTask(1, datapb.ImportTaskStateV2_InProgress)))
	s.NoError(s.importMeta.AddTask(context.TODO(), newTask(2, datapb.ImportTaskStateV2_Pending)))
	s.NoError(s.importMeta.AddTask(context.TODO(), newTask(3, datapb.ImportTaskStateV2_Failed, 10)))

	s.catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	s.NoError(s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:          10,
			State:       commonpb.SegmentState_Importing,
			IsImporting: true,
		},
	}))

	// Orphan tasks are skipped just as they were when the inspector iterated jobs first.
	s.inspector.Reload()
	s.inspector.inspect()
	s.Equal(commonpb.SegmentState_Importing, s.meta.GetSegment(context.TODO(), 10).GetState())
}

func (s *ImportInspectorSuite) TestReloadEnqueuesInProgressTasks() {
	for _, jobID := range []int64{1, 2} {
		job := &Job{
			ImportJob: &datapb.ImportJob{
				JobID:        jobID,
				CollectionID: s.collectionID,
				TimeoutTs:    math.MaxUint64,
				Schema:       &schemapb.CollectionSchema{},
			},
			Tr: timerecord.NewTimeRecorder("import job"),
		}
		s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
		s.NoError(s.importMeta.AddJob(context.TODO(), job))
	}

	addTask := func(jobID, taskID int64) {
		task := &Task{
			ImportMeta: s.importMeta,
			Tr:         timerecord.NewTimeRecorder("import task"),
		}
		task.Task.Store(&datapb.ImportTaskV2{
			JobID:        jobID,
			TaskID:       taskID,
			CollectionID: s.collectionID,
			State:        datapb.ImportTaskStateV2_InProgress,
		})
		s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		s.NoError(s.importMeta.AddTask(context.TODO(), task))
	}
	addTask(2, 4)
	addTask(1, 3)
	addTask(2, 2)
	addTask(1, 1)

	var enqueued []int64
	s.inspector.scheduler.(*task2.MockGlobalScheduler).EXPECT().
		Enqueue(mock.Anything).
		Run(func(task task2.Task) { enqueued = append(enqueued, task.GetTaskID()) }).
		Times(4)
	s.inspector.Reload()
	s.ElementsMatch([]int64{1, 2, 3, 4}, enqueued)
}

func TestImportInspector(t *testing.T) {
	suite.Run(t, new(ImportInspectorSuite))
}

func TestImportInspectorSkipsPendingTasksOfTerminalJobs(t *testing.T) {
	for _, state := range []internalpb.ImportJobState{
		internalpb.ImportJobState_Failed, internalpb.ImportJobState_Completed,
	} {
		t.Run(state.String(), func(t *testing.T) {
			importMeta := NewMockImportMeta(t)
			scheduler := task2.NewMockGlobalScheduler(t)
			inspector := NewImportInspector(context.Background(), nil, importMeta, scheduler, nil).(*Inspector)
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: state}}
			preImport := &PreImportTask{}
			preImport.Task.Store(&datapb.PreImportTask{JobID: 1, TaskID: 10, State: datapb.ImportTaskStateV2_Pending})
			importing := &Task{}
			importing.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 20, State: datapb.ImportTaskStateV2_Pending})
			importMeta.EXPECT().GetJobBy(mock.Anything).Return([]ImportJob{job}).Once()
			importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1)).Return([]ImportTask{preImport, importing}).Once()
			inspector.inspect()
		})
	}
}

func TestImportInspectorSchedulesV3PendingTasksWithoutJobGate(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	scheduler := task2.NewMockGlobalScheduler(t)
	inspector := NewImportInspector(ctx, nil, importMeta, scheduler, nil).(*Inspector)
	tasks := []ImportTask{
		newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID}, importMeta, nil, nil),
		NewImportTaskV3(&datapb.ImportTaskV3{JobId: 2, TaskId: 20, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID}, importMeta, nil, nil),
	}
	for _, task := range tasks {
		scheduler.EXPECT().Enqueue(task).Once()
		inspector.processPendingTask(task)
	}
}

// TestImportInspectorReshardDispatchGate pins that a Pending ReshardTask is
// enqueued only while the job can accept the dispatch (Pending/Resharding); in
// the early pre-reshard states the inspector skips it, because the task is
// persisted a moment before the job advances to Resharding.
func TestImportInspectorReshardDispatchGate(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		state    internalpb.ImportJobState
		dispatch bool
	}{
		{internalpb.ImportJobState_Resharding, true},
		{internalpb.ImportJobState_Pending, true},
		{internalpb.ImportJobState_PreImporting, false},
		{internalpb.ImportJobState_AssigningIDRange, false},
		{internalpb.ImportJobState_Planning, false},
	} {
		t.Run(tc.state.String(), func(t *testing.T) {
			importMeta := NewMockImportMeta(t)
			scheduler := task2.NewMockGlobalScheduler(t)
			inspector := NewImportInspector(ctx, nil, importMeta, scheduler, nil).(*Inspector)
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: tc.state}}
			task := newReshardTask(&datapb.ReshardTask{
				JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID,
			}, importMeta, nil, nil)
			importMeta.EXPECT().GetJobBy(mock.Anything).Return([]ImportJob{job}).Once()
			importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1)).Return([]ImportTask{task}).Once()
			if tc.dispatch {
				scheduler.EXPECT().Enqueue(task).Once()
			}

			inspector.inspect()
		})
	}
}
