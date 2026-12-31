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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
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

	catalog    *mocks.GenericCatalog
	alloc      *allocator.MockAllocator
	meta       *meta.Meta
	importMeta ImportMeta
	inspector  *Inspector
}

func (s *ImportInspectorSuite) SetupTest() {
	var err error

	s.collectionID = 1

	s.catalog = mocks.NewGenericCatalog(s.T())
	s.catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType, metastore.GlobalStatsType, metastore.ImportGlobalStatsType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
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
	}
	err = s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	mocks.ExpectSegmentWrites(s.catalog, nil)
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

	mocks.ExpectSegmentWrites(s.catalog, nil)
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

	mocks.ExpectSegmentWrites(s.catalog, nil)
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
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything).Return([]ImportJob{job}).Once()
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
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
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything).Return([]ImportJob{job}).Once()
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1)).Return([]ImportTask{task}).Once()
			if tc.dispatch {
				scheduler.EXPECT().Enqueue(task).Once()
			}

			inspector.inspect()
		})
	}
}

func TestImportInspectorSkipsRetainedCompletedJobsWithRealMeta(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)

	// Add 20 retained Completed V3 jobs with completed tasks plus 1 active job with a Pending task.
	for i := int64(1); i <= 20; i++ {
		require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
			JobID: i, State: internalpb.ImportJobState_Completed, Version: internalpb.ImportVersion_ImportVersionV3,
		}}))
		require.NoError(t, im.AddTask(ctx, newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: i, TaskId: i * 10, State: datapb.ImportTaskStateV2_Completed,
		}, im)))
	}
	require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
		JobID: 100, State: internalpb.ImportJobState_PreImporting, Version: internalpb.ImportVersion_ImportVersionV3,
	}}))
	pendingTask := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 100, TaskId: 1000, State: datapb.ImportTaskStateV2_Pending,
	}, im)
	require.NoError(t, im.AddTask(ctx, pendingTask))

	scheduler := task2.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(pendingTask).Once()

	inspector := NewImportInspector(ctx, nil, im, scheduler, nil).(*Inspector)
	require.Len(t, im.GetJobBy(ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)), 1)
	inspector.inspect()
}

func TestImportInspectorEventFilter(t *testing.T) {
	inspector := NewImportInspector(context.Background(), nil, nil, nil, nil).(*Inspector)
	drainDirty := func() []int64 {
		inspector.workMu.Lock()
		defer inspector.workMu.Unlock()
		ids := inspector.dirty.Collect()
		clear(inspector.dirty)
		return ids
	}

	// Per-task Pending AddTask / retry-Pending UpdateTask must NOT wake Inspector
	// (avoids O(N^2) rescans during batch task creation and premature dispatch before
	// Planning finishes UpdateRequestedDiskSize).
	planningJob := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: internalpb.ImportJobState_Planning, Version: internalpb.ImportVersion_ImportVersionV3}}
	itV3 := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending}, nil, nil, nil)
	inspector.onImportEvent(TaskChangeEvent{Task: itV3, Job: planningJob})
	require.Empty(t, drainDirty())

	inspector.onImportEvent(TaskChangeEvent{Task: itV3, PrevState: datapb.ImportTaskStateV2_InProgress, Job: planningJob})
	require.Empty(t, drainDirty())

	// V3 Failed job / V3 Failed task must NOT wake Inspector (ProcessFailed is V2-only).
	v3Failed := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: internalpb.ImportJobState_Failed, Version: internalpb.ImportVersion_ImportVersionV3}}
	inspector.onImportEvent(JobChangeEvent{Before: planningJob, After: v3Failed})
	require.Empty(t, drainDirty())

	itV3Failed := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Failed}, nil, nil, nil)
	inspector.onImportEvent(TaskChangeEvent{Task: itV3Failed, PrevState: datapb.ImportTaskStateV2_InProgress, Job: v3Failed})
	require.Empty(t, drainDirty())

	// Job transitions into PreImporting / Resharding / Importing wake Inspector in batch.
	for _, nextState := range []internalpb.ImportJobState{
		internalpb.ImportJobState_PreImporting,
		internalpb.ImportJobState_Resharding,
		internalpb.ImportJobState_Importing,
	} {
		after := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: nextState, Version: internalpb.ImportVersion_ImportVersionV3}}
		inspector.onImportEvent(JobChangeEvent{Before: planningJob, After: after})
		require.Equal(t, []int64{1}, drainDirty())
	}

	// Failed job/task events do not wake Inspector; V2 Failed cleanup is handled by inspect()
	// via the (V2, Failed) index bucket.
	v2Importing := &Job{ImportJob: &datapb.ImportJob{JobID: 2, State: internalpb.ImportJobState_Importing, Version: internalpb.ImportVersion_ImportVersionV2}}
	v2Failed := &Job{ImportJob: &datapb.ImportJob{JobID: 2, State: internalpb.ImportJobState_Failed, Version: internalpb.ImportVersion_ImportVersionV2}}
	inspector.onImportEvent(JobChangeEvent{Before: v2Importing, After: v2Failed})
	require.Empty(t, drainDirty())

	v2Task := &Task{}
	v2Task.Task.Store(&datapb.ImportTaskV2{JobID: 2, TaskID: 20, State: datapb.ImportTaskStateV2_Failed, SegmentIDs: []int64{100}})
	inspector.onImportEvent(TaskChangeEvent{Task: v2Task, PrevState: datapb.ImportTaskStateV2_InProgress, Job: v2Failed})
	require.Empty(t, drainDirty())
}

// inspectReadyMeta signals once Inspector.Start's initial inspect() pass has
// finished (after Subscribe and both initial GetJobBy queries), preventing
// event-driven tests from racing their mutations against the startup scan.
type inspectReadyMeta struct {
	ImportMeta
	initialCalls atomic.Int32
	initialDone  chan struct{}
}

func (m *inspectReadyMeta) GetJobBy(ctx context.Context, filters ...ImportJobFilter) []ImportJob {
	jobs := m.ImportMeta.GetJobBy(ctx, filters...)
	if m.initialCalls.Add(1) == 2 {
		close(m.initialDone)
	}
	return jobs
}

func TestImportInspectorEventDrivenWakeup(t *testing.T) {
	ctx := context.Background()
	im := &inspectReadyMeta{
		ImportMeta:  newTestImportMeta(t),
		initialDone: make(chan struct{}),
	}

	enqueuedCh := make(chan ImportTask, 8)
	scheduler := task2.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(task task2.Task) {
		enqueuedCh <- task.(ImportTask)
	}).Maybe()

	oldInterval := Params.DataCoordCfg.ImportScheduleInterval.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportScheduleInterval.SwapTempValue(oldInterval)

	inspector := NewImportInspector(ctx, nil, im, scheduler, nil).(*Inspector)
	done := make(chan struct{})
	go func() {
		defer close(done)
		inspector.Start()
	}()
	defer func() {
		inspector.Close()
		<-done
	}()

	<-im.initialDone

	// Batch AddTask in AssigningIDRange / Planning followed by state transition wakes
	// Inspector once per stage and dispatches all tasks after requested disk size is persisted.
	require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
		JobID:   1,
		State:   internalpb.ImportJobState_AssigningIDRange,
		Version: internalpb.ImportVersion_ImportVersionV3,
	}}))
	rt := newReshardTask(&datapb.ReshardTask{
		JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID,
	}, im, nil, nil)
	require.NoError(t, im.AddTask(ctx, rt))
	require.NoError(t, im.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Resharding)))
	select {
	case got := <-enqueuedCh:
		require.Equal(t, int64(10), got.GetTaskID())
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event-driven ReshardTask dispatch after Resharding transition")
	}

	require.NoError(t, im.AddJob(ctx, &Job{ImportJob: &datapb.ImportJob{
		JobID:   2,
		State:   internalpb.ImportJobState_Planning,
		Version: internalpb.ImportVersion_ImportVersionV3,
	}}))
	for _, tid := range []int64{20, 21} {
		it := NewImportTaskV3(&datapb.ImportTaskV3{
			JobId: 2, TaskId: tid, State: datapb.ImportTaskStateV2_Pending, NodeId: meta.NullNodeID,
		}, im, nil, nil)
		require.NoError(t, im.AddTask(ctx, it))
	}
	require.NoError(t, im.UpdateJob(ctx, 2,
		UpdateJobState(internalpb.ImportJobState_Importing),
		UpdateRequestedDiskSize(4096),
	))
	var gotIDs []int64
	for range 2 {
		select {
		case got := <-enqueuedCh:
			require.Equal(t, int64(4096), im.GetJob(ctx, 2).GetRequestedDiskSize())
			gotIDs = append(gotIDs, got.GetTaskID())
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for batch ImportTaskV3 dispatch after Importing transition")
		}
	}
	require.ElementsMatch(t, []int64{20, 21}, gotIDs)
}
