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

package datacoord

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	broker2 "github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type ImportCheckerSuite struct {
	suite.Suite

	jobID      int64
	importMeta bulkimport.ImportMeta
	checker    *bulkimport.Checker
	alloc      *allocator.MockAllocator
}

func (s *ImportCheckerSuite) SetupTest() {
	dm := &domainMetas{}

	catalog := mocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().ListSegmentChangeGroups(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListReshardTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListImportTasksV3(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSnapshots(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListExternalCollectionRefreshJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListExternalCollectionRefreshTasks(mock.Anything).Return(nil, nil)

	s.alloc = allocator.NewMockAllocator(s.T())

	broker := broker2.NewMockBroker(s.T())
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(nil, nil)

	mt, err := meta.NewMeta(context.TODO(), catalog, nil, broker, loadDomainMetas(catalog, nil, dm))
	s.NoError(err)

	importMeta, err := bulkimport.NewImportMeta(context.TODO(), catalog, s.alloc, mt)
	s.NoError(err)
	s.importMeta = importMeta

	ci := compaction.NewMockCompactionInspector(s.T())

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, collID int64) (*meta.CollectionInfo, error) {
		return &meta.CollectionInfo{
			ID: collID,
		}, nil
	}).Maybe()

	checker := bulkimport.NewImportChecker(context.TODO(), mt, dm.indexMeta, broker, s.alloc, importMeta, ci, handler, nil, nil, bulkimport.ImportCheckerHooks{}).(*bulkimport.Checker)
	s.checker = checker

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: 1,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"ch0"},
			State:        internalpb.ImportJobState_Pending,
			TimeoutTs:    1000,
			CleanupTs:    tsoutil.ComposeTSByTime(time.Now()),
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			Files: []*internalpb.ImportFile{
				{
					Id:    1,
					Paths: []string{"a.json"},
				},
				{
					Id:    2,
					Paths: []string{"b.json"},
				},
				{
					Id:    3,
					Paths: []string{"c.json"},
				},
			},
		},
	}

	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	err = s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)
	s.jobID = job.GetJobID()
}

func (s *ImportCheckerSuite) TestLogStats() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:  s.jobID,
		TaskID: 1,
		State:  datapb.ImportTaskStateV2_Failed,
	}
	pit1 := &bulkimport.PreImportTask{
		Tr: timerecord.NewTimeRecorder("preimport task"),
	}
	pit1.Task.Store(preImportTaskProto)
	err := s.importMeta.AddTask(context.TODO(), pit1)
	s.NoError(err)

	importTaskProto := &datapb.ImportTaskV2{
		JobID:      s.jobID,
		TaskID:     2,
		SegmentIDs: []int64{10, 11, 12},
		State:      datapb.ImportTaskStateV2_Pending,
	}
	it1 := &bulkimport.Task{
		Tr: timerecord.NewTimeRecorder("import task"),
	}
	it1.Task.Store(importTaskProto)
	err = s.importMeta.AddTask(context.TODO(), it1)
	s.NoError(err)

	s.checker.LogTaskStats()
}

func (s *ImportCheckerSuite) TestCheckJob() {
	job := s.importMeta.GetJob(context.TODO(), s.jobID)

	// test checkPendingJob
	alloc := s.alloc
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)

	s.checker.CheckPendingJob(context.Background(), job)
	preimportTasks := s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
	s.Equal(2, len(preimportTasks))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())
	s.checker.CheckPendingJob(context.Background(), job) // no lack
	preimportTasks = s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
	s.Equal(2, len(preimportTasks))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	// test checkPreImportingJob
	fileStats := []*datapb.ImportFileStats{
		{
			TotalRows: 100,
		},
	}
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	for _, t := range preimportTasks {
		err := s.importMeta.UpdateTask(context.TODO(), t.GetTaskID(),
			bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed), bulkimport.UpdateFileStats(fileStats))
		s.NoError(err)
	}

	job = s.restampSuiteJobRanges()
	s.checker.CheckPreImportingJob(job)
	importTasks := s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
	s.Equal(1, len(importTasks))
	s.Equal(internalpb.ImportJobState_Importing, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())
	s.checker.CheckPreImportingJob(job) // no lack
	importTasks = s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
	s.Equal(1, len(importTasks))
	s.Equal(internalpb.ImportJobState_Importing, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	// test checkImportingJob
	s.checker.CheckImportingJob(job)
	s.Equal(internalpb.ImportJobState_Importing, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())
	for _, t := range importTasks {
		task := s.importMeta.GetTask(context.TODO(), t.GetTaskID())
		for _, id := range task.(*bulkimport.Task).GetSegmentIDs() {
			segment := s.checker.Meta.GetSegment(context.TODO(), id)
			s.Equal(true, segment.GetIsImporting())
		}
	}
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	// AlterSegments is no longer called from checkIndexBuildingJob (unsetSegmentImporting removed);
	// the upstream checkImportingJob path may still invoke it. Loosen to .Maybe().
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveChannelCheckpoint(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	targetSegmentIDs := make([]int64, 0)
	for _, t := range importTasks {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            rand.Int63(),
				State:         commonpb.SegmentState_Flushed,
				IsImporting:   true,
				InsertChannel: "ch0",
				NumOfRows:     1000,
			},
		}
		err := s.checker.Meta.AddSegment(context.Background(), segment)
		s.NoError(err)
		targetSegmentID := rand.Int63()
		err = s.importMeta.UpdateTask(context.TODO(), t.GetTaskID(), bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed),
			bulkimport.UpdateSegmentIDs([]int64{segment.GetID()}), bulkimport.UpdateStatsSegmentIDs([]int64{targetSegmentID}))
		s.NoError(err)
		targetSegmentIDs = append(targetSegmentIDs, targetSegmentID)
		err = s.checker.Meta.UpdateChannelCheckpoint(context.TODO(), segment.GetInsertChannel(), &msgpb.MsgPosition{MsgID: []byte{0}})
		s.NoError(err)
	}
	s.checker.CheckImportingJob(job)
	s.Equal(internalpb.ImportJobState_Sorting, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	// test check stats job
	s.checker.Meta.AddCollection(&meta.CollectionInfo{ID: job.GetCollectionID()})
	alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil).Maybe()
	cim := s.checker.Ci.(*compaction.MockCompactionInspector)
	cim.EXPECT().EnqueueCompaction(mock.Anything).Return(nil)

	s.checker.CheckSortingJob(job)
	s.Equal(internalpb.ImportJobState_Sorting, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	for _, segmentID := range targetSegmentIDs {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            segmentID,
				State:         commonpb.SegmentState_Flushed,
				IsImporting:   true,
				InsertChannel: "ch0",
				IsSorted:      true,
			},
		}
		err := s.checker.Meta.AddSegment(context.Background(), segment)
		s.NoError(err)
	}

	s.checker.CheckSortingJob(job)
	s.Equal(internalpb.ImportJobState_IndexBuilding, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	// test check IndexBuilding job — transitions to Uncommitted, segments keep is_importing=true
	// until HandleCommitVchannel runs after the WAL commit fence.
	s.checker.CheckIndexBuildingJob(job)
	for _, t := range importTasks {
		task := s.importMeta.GetTask(context.TODO(), t.GetTaskID())
		for _, id := range task.(*bulkimport.Task).GetSegmentIDs() {
			segment := s.checker.Meta.GetSegment(context.TODO(), id)
			s.Equal(true, segment.GetIsImporting(), "is_importing must stay true until HandleCommitVchannel")
		}
	}
	s.Equal(internalpb.ImportJobState_Uncommitted, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())
}

func (s *ImportCheckerSuite) manuallyUpdateJob(jobID int64, actions ...bulkimport.UpdateJobAction) {
	mt := s.importMeta.(*bulkimport.Meta)
	current := mt.GetJob(context.TODO(), jobID).(*bulkimport.Job)
	cloned := current.Clone().(*bulkimport.Job)
	for _, action := range actions {
		action(cloned)
	}
	mt.SetJobForTest(cloned)
}

// restampSuiteJobRanges clones the suite job with a non-nil reserved range on every file
// and returns the replaced job. It makes jobIDRangesSet true, so checkPreImportingJob runs
// its tail instead of parking the job in AssigningIDRange. Tests that use it set their
// preimport fileStats without an ImportFile, so the gate's per-file lookup (by
// ImportFile.Id) finds no matching job file and skips the count comparison.
func (s *ImportCheckerSuite) restampSuiteJobRanges() bulkimport.ImportJob {
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		for i, f := range job.GetFiles() {
			f.IdRange = &commonpb.IDRange{Begin: int64(1000 * (i + 1)), End: int64(1000 * (i + 2))}
		}
	})
	return s.importMeta.GetJob(context.TODO(), s.jobID)
}

func (s *ImportCheckerSuite) TestCheckJob_Failed() {
	mockErr := errors.New("mock err")
	job := s.importMeta.GetJob(context.TODO(), s.jobID)

	// test checkPendingJob
	alloc := s.alloc
	alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, nil)
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(mockErr)

	s.checker.CheckPendingJob(context.Background(), job)
	preimportTasks := s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
	s.Equal(0, len(preimportTasks))
	s.Equal(internalpb.ImportJobState_Pending, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	alloc.ExpectedCalls = nil
	alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, mockErr)
	s.checker.CheckPendingJob(context.Background(), job)
	preimportTasks = s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
	s.Equal(0, len(preimportTasks))
	s.Equal(internalpb.ImportJobState_Pending, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	alloc.ExpectedCalls = nil
	alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, nil)
	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	s.checker.CheckPendingJob(context.Background(), job)
	preimportTasks = s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
	s.Equal(2, len(preimportTasks))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	// test checkPreImportingJob
	fileStats := []*datapb.ImportFileStats{
		{
			TotalRows: 100,
		},
	}
	for _, t := range preimportTasks {
		err := s.importMeta.UpdateTask(context.TODO(), t.GetTaskID(),
			bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed), bulkimport.UpdateFileStats(fileStats))
		s.NoError(err)
	}

	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(mockErr)
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	job = s.restampSuiteJobRanges()
	s.checker.CheckPreImportingJob(job)
	importTasks := s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
	s.Equal(0, len(importTasks))
	s.Equal(internalpb.ImportJobState_Failed, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	alloc.ExpectedCalls = nil
	alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, mockErr)
	s.manuallyUpdateJob(job.GetJobID(), bulkimport.UpdateJobState(internalpb.ImportJobState_PreImporting))
	s.checker.CheckPreImportingJob(job)
	importTasks = s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
	s.Equal(0, len(importTasks))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())

	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	alloc.ExpectedCalls = nil
	alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, nil)
	s.checker.CheckPreImportingJob(job)
	importTasks = s.importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
	s.Equal(1, len(importTasks))
	s.Equal(internalpb.ImportJobState_Importing, s.importMeta.GetJob(context.TODO(), job.GetJobID()).GetState())
}

func (s *ImportCheckerSuite) TestCheckTimeout() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)

	taskProto := &datapb.PreImportTask{
		TaskID: 1,
		State:  datapb.ImportTaskStateV2_InProgress,
	}
	task := &bulkimport.PreImportTask{
		Tr: timerecord.NewTimeRecorder("preimport task"),
	}
	task.Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), task)
	s.NoError(err)
	s.checker.TryTimeoutJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Failed, job.GetState())
	s.Equal("import timeout", job.GetReason())
}

// A committing job has already broadcast its commit fence, and its per-vchannel
// callbacks may have made segments visible to queries, so a timeout must leave it
// alone rather than fail it and drop those segments.
func (s *ImportCheckerSuite) TestCheckTimeoutSkipCommittingJob() {
	err := s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Committing))
	s.NoError(err)

	s.checker.TryTimeoutJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Committing, job.GetState())
	s.Empty(job.GetReason())
}

// runGCLoop evaluates a snapshot taken at the start of the tick. A job that
// entered Committing after the snapshot must still not be failed.
func (s *ImportCheckerSuite) TestCheckTimeoutStaleSnapshotCommittingJob() {
	err := s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Uncommitted))
	s.NoError(err)
	staleSnapshot := s.importMeta.GetJob(context.TODO(), s.jobID)

	err = s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Committing))
	s.NoError(err)

	s.checker.TryTimeoutJob(staleSnapshot)

	// Only the state is asserted: UpdateJobReason in the same UpdateJob call still
	// applies, and reason is surfaced to clients only for Failed jobs.
	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Committing, job.GetState())
}

func (s *ImportCheckerSuite) TestUpdateJobStateRefusesFailingCommittedJob() {
	for _, state := range []internalpb.ImportJobState{
		internalpb.ImportJobState_Committing,
		internalpb.ImportJobState_Completed,
	} {
		job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 1, State: state}}
		bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)(job)
		s.Equal(state, job.GetState())
	}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 1, State: internalpb.ImportJobState_Uncommitted}}
	bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)(job)
	s.Equal(internalpb.ImportJobState_Failed, job.GetState())
}

func (s *ImportCheckerSuite) TestCheckFailure() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)

	taskProto := &datapb.ImportTaskV2{
		JobID:            s.jobID,
		TaskID:           1,
		State:            datapb.ImportTaskStateV2_Pending,
		SegmentIDs:       []int64{2},
		SortedSegmentIDs: []int64{3},
	}
	it := &bulkimport.Task{
		Tr: timerecord.NewTimeRecorder("import task"),
	}
	it.Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), it)
	s.NoError(err)

	s.checker.CheckFailedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	tasks := s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithStates(datapb.ImportTaskStateV2_Failed))
	s.Equal(1, len(tasks))

	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(errors.New("mock error"))
	s.checker.CheckFailedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	tasks = s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithStates(datapb.ImportTaskStateV2_Failed))
	s.Equal(1, len(tasks))

	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	s.checker.CheckFailedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	tasks = s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithStates(datapb.ImportTaskStateV2_Failed))
	s.Equal(1, len(tasks))
}

func TestSnapshotImportTaskFailureDoesNotPublishPartialOutput(t *testing.T) {
	ctx := t.Context()
	const (
		jobID        int64 = 1
		collectionID int64 = 100
		partitionID  int64 = 101
		channelName        = "v1"
		taskA        int64 = 10
		taskB        int64 = 20
		segmentA     int64 = 1001
		segmentB     int64 = 1002
		existingID   int64 = 1003
		nodeID       int64 = 7
	)

	mt, dm, err := newMemoryMetaWithDomainMetas(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: collectionID, Schema: meta.NewTestSchema()})
	for _, id := range []int64{segmentA, segmentB} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: collectionID, PartitionID: partitionID, InsertChannel: channelName,
			State: commonpb.SegmentState_Importing, IsImporting: true, StorageVersion: storage.StorageV3,
		})))
	}
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: existingID, CollectionID: collectionID, PartitionID: partitionID, InsertChannel: channelName,
		State: commonpb.SegmentState_Flushed, NumOfRows: 1, CommitTimestamp: 50,
		StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/100/101/1003", 1),
	})))
	existing := mt.GetSegment(ctx, existingID).Clone()
	// Seed the tasks in the catalog and use the normal loader to attach their dependencies.
	for _, ids := range [][2]int64{{taskA, segmentA}, {taskB, segmentB}} {
		require.NoError(t, mt.Catalog.SaveImportTask(ctx, &datapb.ImportTaskV2{
			JobID: jobID, TaskID: ids[0], NodeID: nodeID, CollectionID: collectionID,
			State: datapb.ImportTaskStateV2_InProgress, SegmentIDs: []int64{ids[1]},
		}))
	}
	imports, err := bulkimport.NewImportMeta(ctx, mt.Catalog, nil, mt)
	require.NoError(t, err)
	require.NoError(t, imports.AddJob(ctx, bulkimport.NewJob(&datapb.ImportJob{
		JobID: jobID, CollectionID: collectionID, PartitionIDs: []int64{partitionID},
		Vchannels: []string{channelName}, State: internalpb.ImportJobState_Importing,
		Options: append(bulkimport.SnapshotImportTestOptions(), &commonpb.KeyValuePair{
			Key: importutilv2.AutoCommitKey, Value: "false",
		}),
	})))
	server := &Server{ctx: ctx, meta: mt, domainMetas: *dm, importMeta: imports}
	handler := newServerHandler(server)
	channel := &meta.ChannelMeta{
		Name: channelName, CollectionID: collectionID,
		StartPosition: &msgpb.MsgPosition{ChannelName: channelName, Timestamp: 1},
	}
	assertRecovery := func(stage string) {
		t.Helper()
		recovery := handler.GetQueryVChanPositions(channel, partitionID)
		require.Equal(t, []int64{existingID}, recovery.GetFlushedSegmentIds(), stage)
		require.Empty(t, recovery.GetUnflushedSegmentIds(), stage)
	}

	workers := session.NewMockCluster(t)
	checker := bulkimport.NewImportChecker(ctx, mt, dm.indexMeta, nil, nil, imports,
		nil, handler, workers, nil, bulkimport.ImportCheckerHooks{}).(*bulkimport.Checker)
	outputManifest := packed.MarshalManifestPath("files/insert_log/100/101/1001", 1)
	workers.EXPECT().QueryImport(nodeID, &datapb.QueryImportRequest{JobID: jobID, TaskID: taskA}).
		Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_Completed,
			ImportSegmentsInfo: []*datapb.ImportSegmentInfo{{
				SegmentID: segmentA, ImportedRows: 4, ManifestPath: outputManifest,
				Stats: &datapb.Statistics{TimestampFrom: 100, TimestampTo: 103},
			}},
		}, nil).Once()
	imports.GetTask(ctx, taskA).QueryTaskOnWorker(workers)
	require.Equal(t, datapb.ImportTaskStateV2_Completed, imports.GetTask(ctx, taskA).GetState())
	output := mt.GetSegment(ctx, segmentA)
	require.Equal(t, int64(4), output.GetNumOfRows())
	require.Equal(t, outputManifest, output.GetManifestPath())
	require.Equal(t, commonpb.SegmentState_Flushed, output.GetState())
	require.True(t, output.GetIsImporting())
	checker.CheckImportingJob(imports.GetJob(ctx, jobID))
	require.Equal(t, internalpb.ImportJobState_Importing, imports.GetJob(ctx, jobID).GetState())
	assertRecovery("after task A completes while task B is still running")

	const failure = "second snapshot import task could not read its source"
	workers.EXPECT().QueryImport(nodeID, &datapb.QueryImportRequest{JobID: jobID, TaskID: taskB}).
		Return(&datapb.QueryImportResponse{State: datapb.ImportTaskStateV2_Failed, Reason: failure}, nil).Once()
	imports.GetTask(ctx, taskB).QueryTaskOnWorker(workers)
	failedJob := imports.GetJob(ctx, jobID)
	require.Equal(t, internalpb.ImportJobState_Failed, failedJob.GetState())
	require.Equal(t, failure, failedJob.GetReason())
	checker.CheckFailedJob(failedJob)
	require.Equal(t, datapb.ImportTaskStateV2_Failed, imports.GetTask(ctx, taskA).GetState())
	require.Equal(t, datapb.ImportTaskStateV2_Failed, imports.GetTask(ctx, taskB).GetState())

	assertRecovery("after task B fails and the failed job is processed")

	server.UpdateStateCode(commonpb.StateCode_Healthy)
	status, err := server.CommitImport(ctx, &datapb.CommitImportRequest{JobId: jobID})
	require.NoError(t, err)
	commitErr := merr.Error(status)
	require.ErrorIs(t, commitErr, merr.ErrImportFailed)
	require.ErrorContains(t, commitErr, "expected Uncommitted")
	afterCommit := imports.GetJob(ctx, jobID)
	require.Equal(t, internalpb.ImportJobState_Failed, afterCommit.GetState())
	require.Empty(t, afterCommit.GetCommittedVchannels())
	for _, id := range []int64{segmentA, segmentB} {
		segment := mt.GetSegment(ctx, id)
		require.Zero(t, segment.GetCommitTimestamp())
	}
	assertRecovery("after rejected commit")
	require.True(t, proto.Equal(existing.SegmentInfo, mt.GetSegment(ctx, existingID).SegmentInfo))
}

func (s *ImportCheckerSuite) TestCheckGC() {
	mockErr := errors.New("mock err")

	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)

	taskProto := &datapb.ImportTaskV2{
		JobID:            s.jobID,
		TaskID:           1,
		State:            datapb.ImportTaskStateV2_InProgress,
		SegmentIDs:       []int64{2},
		SortedSegmentIDs: []int64{3},
	}

	task := &bulkimport.Task{
		Tr: timerecord.NewTimeRecorder("import task"),
	}
	task.Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// not failed or completed
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	err = s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Failed))
	s.NoError(err)

	// not reach cleanup ts
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))
	GCRetention := Params.DataCoordCfg.ImportTaskRetention.GetAsDuration(time.Second)
	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	job.(*bulkimport.Job).CleanupTs = tsoutil.AddPhysicalDurationOnTs(job.GetCleanupTs(), GCRetention*-2)
	err = s.importMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// origin segment not dropped
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))
	err = s.importMeta.UpdateTask(context.TODO(), task.GetTaskID(), bulkimport.UpdateSegmentIDs([]int64{}))
	s.NoError(err)

	// stats segment not dropped
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))
	err = s.importMeta.UpdateTask(context.TODO(), task.GetTaskID(), bulkimport.UpdateStatsSegmentIDs([]int64{}))
	s.NoError(err)

	// task is not dropped
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))
	err = s.importMeta.UpdateTask(context.TODO(), task.GetTaskID(), bulkimport.UpdateNodeID(meta.NullNodeID))
	s.NoError(err)

	// remove task failed
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(mockErr)
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))

	// remove job failed
	catalog.ExpectedCalls = nil
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(mockErr)
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))

	// normal case
	catalog.ExpectedCalls = nil
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID)))
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

func (s *ImportCheckerSuite) TestCheckGCPreImportWorkerCleanup() {
	s.checkGCWorkerCleanup(bulkimport.PreImportTaskType)
}

func (s *ImportCheckerSuite) TestCheckGCImportWorkerCleanup() {
	s.checkGCWorkerCleanup(bulkimport.ImportTaskType)
}

func (s *ImportCheckerSuite) checkGCWorkerCleanup(taskType bulkimport.TaskType) {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)))
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) { job.(*bulkimport.Job).CleanupTs = 1 })

	const taskID, nodeID = int64(1), int64(17)
	var gcTask bulkimport.ImportTask
	if taskType == bulkimport.PreImportTaskType {
		catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
		catalog.EXPECT().DropPreImportTask(mock.Anything, taskID).Return(nil).Once()
		preImport := &bulkimport.PreImportTask{ImportMeta: s.importMeta}
		preImport.Task.Store(&datapb.PreImportTask{
			JobID: s.jobID, TaskID: taskID, NodeID: nodeID, State: datapb.ImportTaskStateV2_Failed,
		})
		gcTask = preImport
	} else {
		catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
		catalog.EXPECT().DropImportTask(mock.Anything, taskID).Return(nil).Once()
		importing := &bulkimport.Task{ImportMeta: s.importMeta}
		importing.Task.Store(&datapb.ImportTaskV2{
			JobID: s.jobID, TaskID: taskID, NodeID: nodeID, State: datapb.ImportTaskStateV2_Failed,
		})
		gcTask = importing
	}
	s.NoError(s.importMeta.AddTask(context.TODO(), gcTask))
	cluster := session.NewMockCluster(s.T())
	s.checker.Cluster = cluster
	s.checker.Scheduler = task.NewGlobalTaskScheduler(context.TODO(), cluster)

	// Simulate a failed task restored from metadata: the scheduler no longer
	// owns it, but its previous worker assignment still needs cleanup.
	cluster.EXPECT().DropImport(nodeID, taskID).Return(errors.New("worker unavailable")).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.NotNil(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(nodeID, s.importMeta.GetTask(context.TODO(), taskID).GetNodeID())

	cluster.EXPECT().DropImport(nodeID, taskID).Return(nil).Once()
	catalog.EXPECT().DropImportJob(mock.Anything, s.jobID).Return(nil).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Nil(s.importMeta.GetTask(context.TODO(), taskID))
	s.Nil(s.importMeta.GetJob(context.TODO(), s.jobID))
}

func (s *ImportCheckerSuite) TestCheckGCWorkerNotFound() {
	s.setupGCReadyFailedJob()
	s.NoError(s.importMeta.UpdateTask(context.TODO(), 1, bulkimport.UpdateNodeID(17)))
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	cluster := session.NewMockCluster(s.T())
	s.checker.Cluster = cluster
	s.checker.Scheduler = task.NewGlobalTaskScheduler(context.TODO(), cluster)
	cluster.EXPECT().DropImport(int64(17), int64(1)).Return(merr.ErrNodeNotFound).Once()
	catalog.EXPECT().DropImportTask(mock.Anything, int64(1)).Return(nil).Once()
	catalog.EXPECT().DropImportJob(mock.Anything, s.jobID).Return(nil).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Nil(s.importMeta.GetTask(context.TODO(), 1))
	s.Nil(s.importMeta.GetJob(context.TODO(), s.jobID))
}

func (s *ImportCheckerSuite) TestCheckGCWorkerCleanupPersistenceFailure() {
	s.setupGCReadyFailedJob()
	s.NoError(s.importMeta.UpdateTask(context.TODO(), 1, bulkimport.UpdateNodeID(17)))
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.ExpectedCalls = nil
	cluster := session.NewMockCluster(s.T())
	s.checker.Cluster = cluster
	s.checker.Scheduler = task.NewGlobalTaskScheduler(context.TODO(), cluster)
	cluster.EXPECT().DropImport(int64(17), int64(1)).Return(nil).Twice()
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(errors.New("catalog unavailable")).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.NotNil(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(int64(17), s.importMeta.GetTask(context.TODO(), 1).GetNodeID())

	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil).Once()
	catalog.EXPECT().DropImportTask(mock.Anything, int64(1)).Return(nil).Once()
	catalog.EXPECT().DropImportJob(mock.Anything, s.jobID).Return(nil).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Nil(s.importMeta.GetTask(context.TODO(), 1))
	s.Nil(s.importMeta.GetJob(context.TODO(), s.jobID))
}

func (s *ImportCheckerSuite) TestCheckGCReloadsAssignmentAfterFinalize() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	cluster := session.NewMockCluster(s.T())
	scheduler := task.NewMockGlobalScheduler(s.T())
	s.checker.Cluster = cluster
	s.checker.Scheduler = scheduler

	// The task is unassigned in the checker's snapshot, but an in-flight
	// Create finishes before Finalize invokes cleanup.
	scheduler.EXPECT().Finalize(int64(1), mock.Anything).RunAndReturn(func(taskID int64, cleanup func()) {
		s.NoError(s.importMeta.UpdateTask(context.TODO(), taskID,
			bulkimport.UpdateState(datapb.ImportTaskStateV2_InProgress), bulkimport.UpdateNodeID(17)))
		cleanup()
	}).Once()
	cluster.EXPECT().DropImport(int64(17), int64(1)).Return(nil).Once()
	catalog.EXPECT().DropImportTask(mock.Anything, int64(1)).Return(nil).Once()
	catalog.EXPECT().DropImportJob(mock.Anything, s.jobID).Return(nil).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Nil(s.importMeta.GetTask(context.TODO(), 1))
	s.Nil(s.importMeta.GetJob(context.TODO(), s.jobID))
}

func (s *ImportCheckerSuite) TestCheckGCWaitsForFailedStatePersistence() {
	s.setupGCReadyFailedJob()
	s.NoError(s.importMeta.UpdateTask(context.TODO(), 1, bulkimport.UpdateState(datapb.ImportTaskStateV2_Pending)))
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(errors.New("catalog unavailable")).Once()
	s.checker.Scheduler = task.NewGlobalTaskScheduler(context.TODO(), nil)
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.NotNil(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(datapb.ImportTaskStateV2_Pending, s.importMeta.GetTask(context.TODO(), 1).GetState())

	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil).Once()
	catalog.EXPECT().DropImportTask(mock.Anything, int64(1)).Return(nil).Once()
	catalog.EXPECT().DropImportJob(mock.Anything, s.jobID).Return(nil).Once()
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Nil(s.importMeta.GetTask(context.TODO(), 1))
	s.Nil(s.importMeta.GetJob(context.TODO(), s.jobID))
}

// setupGCReadyFailedJob puts the suite's job into a Failed, past-cleanup-ts state with
// a single import task that has no live segments and is unassigned, so checkGC is one
// step away from removing the job (the only remaining gate is the replicate rollback).
func (s *ImportCheckerSuite) setupGCReadyFailedJob() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)

	taskProto := &datapb.ImportTaskV2{
		JobID:  s.jobID,
		TaskID: 1,
		State:  datapb.ImportTaskStateV2_Failed,
		NodeID: meta.NullNodeID,
	}
	task := &bulkimport.Task{Tr: timerecord.NewTimeRecorder("import task")}
	task.Task.Store(taskProto)
	s.NoError(s.importMeta.AddTask(context.TODO(), task))

	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)))
	GCRetention := Params.DataCoordCfg.ImportTaskRetention.GetAsDuration(time.Second)
	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	job.(*bulkimport.Job).CleanupTs = tsoutil.AddPhysicalDurationOnTs(job.GetCleanupTs(), GCRetention*-2)
	s.NoError(s.importMeta.AddJob(context.TODO(), job))
}

// A failed source in a replicating cluster must broadcast RollbackImport before its job
// is GC'd. A transient broadcast error keeps the job alive to retry; once it succeeds the
// job is removed.
func (s *ImportCheckerSuite) TestCheckGCReplicateSourceBroadcastsRollback() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	rollbackCalls := 0
	rollbackErr := errors.New("broadcast failed")
	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		rollbackCalls++
		return rollbackErr
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, true, nil
	}

	// First tick: broadcast fails → job retained (tasks already removed), rollback attempted.
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, rollbackCalls)
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))

	// Next tick: broadcast succeeds → job removed.
	rollbackErr = nil
	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(2, rollbackCalls)
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

// A standby (not the replication primary) gets ErrNotPrimary from the broadcast; that is
// treated as success so its own failed job is still GC'd.
func (s *ImportCheckerSuite) TestCheckGCReplicateNotPrimaryProceeds() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error { return broadcaster.ErrNotPrimary }
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, true, nil
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

// A non-replicating cluster must not broadcast any rollback; the failed job is GC'd as before.
func (s *ImportCheckerSuite) TestCheckGCNonReplicatingSkipsRollback() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	rollbackCalls := 0
	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		rollbackCalls++
		return nil
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, false, nil
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, rollbackCalls)
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

// The replication check reaches the streaming balancer future, which blocks until the
// balancer is registered; checkGC must pass a deadline-bounded ctx so an unregistered
// balancer (datacoord ready before streamingcoord) cannot park the whole checker loop.
func (s *ImportCheckerSuite) TestCheckGCReplicateCheckCtxIsBounded() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error { return nil }
	hasDeadline := false
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		_, hasDeadline = ctx.Deadline()
		return replicateutil.RolePrimary, false, nil
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.True(hasDeadline)
}

// When the replication status cannot be determined (e.g. a transient balancer error during
// shutdown), GC must NOT drop the job: a false "not replicating" would strand a replicating
// peer with no recovery path. The job is retained and no rollback is broadcast.
func (s *ImportCheckerSuite) TestCheckGCReplicateIndeterminateRetainsJob() {
	s.setupGCReadyFailedJob()
	// The task-cleanup loop runs before the replication gate, so the task is removed
	// even though the job itself is retained; DropImportJob must NOT be called.
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)

	rollbackCalls := 0
	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		rollbackCalls++
		return nil
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, false, errors.New("balancer not ready")
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, rollbackCalls)
	s.Equal(1, len(s.importMeta.GetJobBy(context.TODO())))
}

// A permanent rollback error (e.g. the collection was dropped → ErrCollectionNotFound) must
// NOT be retried forever, which would leak the job's metadata. The job is GC'd instead.
func (s *ImportCheckerSuite) TestCheckGCReplicatePermanentRollbackErrRemovesJob() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	rollbackCalls := 0
	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		rollbackCalls++
		return merr.WrapErrCollectionNotFound(job.GetCollectionID())
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, true, nil
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, rollbackCalls)
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

// The rollback broadcast can block until every vchannel append succeeds (or forever on
// an unavailable streamingnode) under the server-lifetime c.ctx; checkGC must pass a
// deadline-bounded ctx so a stuck broadcast cannot park the whole checker loop.
func (s *ImportCheckerSuite) TestCheckGCReplicateRollbackCtxIsBounded() {
	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	hasDeadline := false
	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		_, hasDeadline = ctx.Deadline()
		return nil
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, true, nil
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.True(hasDeadline)
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

// A job without vchannels can never deliver its rollback (Vchannels are fixed at
// creation), so the error must be classified permanent and the job GC'd — while a
// generic ImportSysFailed error must stay transient.
func (s *ImportCheckerSuite) TestCheckGCReplicateNoVchannelsRollbackErrRemovesJob() {
	server := &Server{}
	err := server.broadcastRollbackImportMessage(context.TODO(), &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 1}})
	s.Error(err)
	s.True(bulkimport.IsPermanentRollbackErr(err))
	s.False(bulkimport.IsPermanentRollbackErr(merr.WrapErrImportSysFailedMsg("some transient failure")))

	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil)

	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		return server.broadcastRollbackImportMessage(ctx, &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: job.GetJobID()}})
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, true, nil
	}

	s.checker.CheckGC(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, len(s.importMeta.GetJobBy(context.TODO())))
}

// The GC loop and the state-machine loop must run on separate goroutines: a
// rollback broadcast parked on the ctx-insensitive resource-key lock (or any
// other stall inside checkGC) must delay only GC, never the import state
// machine. This test parks checkGC's rollback forever and asserts the state
// machine still processes another job meanwhile.
func (s *ImportCheckerSuite) TestStateMachineProgressesWhileGCRollbackParked() {
	params := paramtable.Get()
	params.Save(params.DataCoordCfg.ImportCheckIntervalHigh.Key, "0.05")
	params.Save(params.DataCoordCfg.ImportCheckIntervalLow.Key, "0.05")
	defer params.Reset(params.DataCoordCfg.ImportCheckIntervalHigh.Key)
	defer params.Reset(params.DataCoordCfg.ImportCheckIntervalLow.Key)

	s.setupGCReadyFailedJob()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().DropImportTask(mock.Anything, mock.Anything).Return(nil).Maybe()
	// Teardown releases the parked rollback, letting the in-flight checkGC run to
	// completion (RemoveJob, then checkCollection) while the loops shut down.
	catalog.EXPECT().DropImportJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	s.checker.Broker.(*broker2.MockBroker).EXPECT().HasCollection(mock.Anything, mock.Anything).Return(true, nil).Maybe()

	rollbackEntered := make(chan struct{}, 1)
	rollbackRelease := make(chan struct{})
	s.checker.Hooks.RollbackImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		select {
		case rollbackEntered <- struct{}{}:
		default:
		}
		// Park forever, ignoring ctx — simulates the ctx-insensitive lock.
		<-rollbackRelease
		return nil
	}
	s.checker.Hooks.GetReplicationRole = func(ctx context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, true, nil
	}

	go s.checker.Start()
	defer s.checker.Close()
	defer close(rollbackRelease)

	// Wait until the GC loop is parked inside the rollback broadcast.
	select {
	case <-rollbackEntered:
	case <-time.After(10 * time.Second):
		s.FailNow("GC loop never reached the rollback broadcast")
	}

	// Feed the state machine a Failed job with a live task; only the
	// state-machine loop (checkFailedJob → tryFailingTasks) can fail the task.
	jobB := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:          s.jobID + 100,
			CollectionID:   1,
			Vchannels:      []string{"ch1"},
			ReadyVchannels: []string{"ch1"},
			State:          internalpb.ImportJobState_Failed,
			CleanupTs:      tsoutil.ComposeTSByTime(time.Now().Add(24 * time.Hour)), // never GC-ready
		},
	}
	s.NoError(s.importMeta.AddJob(context.TODO(), jobB))
	taskProto := &datapb.ImportTaskV2{
		JobID:  jobB.GetJobID(),
		TaskID: 999,
		State:  datapb.ImportTaskStateV2_Pending,
		NodeID: meta.NullNodeID,
	}
	task := &bulkimport.Task{Tr: timerecord.NewTimeRecorder("import task")}
	task.Task.Store(taskProto)
	s.NoError(s.importMeta.AddTask(context.TODO(), task))

	s.Eventually(func() bool {
		tasks := s.importMeta.GetTaskByJob(context.TODO(), jobB.GetJobID())
		return len(tasks) == 1 && tasks[0].GetState() == datapb.ImportTaskStateV2_Failed
	}, 10*time.Second, 20*time.Millisecond)
}

func (s *ImportCheckerSuite) TestCheckCollection() {
	mockErr := errors.New("mock err")

	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)

	taskProto := &datapb.PreImportTask{
		JobID:  s.jobID,
		TaskID: 1,
		State:  datapb.ImportTaskStateV2_Pending,
	}
	task := &bulkimport.PreImportTask{
		Tr: timerecord.NewTimeRecorder("preimport task"),
	}
	task.Task.Store(taskProto)
	err := s.importMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// no jobs
	s.checker.CheckCollection(1, []bulkimport.ImportJob{})
	s.Equal(internalpb.ImportJobState_Pending, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// collection exist
	broker := s.checker.Broker.(*broker2.MockBroker)
	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(true, nil)
	s.checker.CheckCollection(1, []bulkimport.ImportJob{s.importMeta.GetJob(context.TODO(), s.jobID)})
	s.Equal(internalpb.ImportJobState_Pending, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// HasCollection failed
	s.checker.Broker = broker2.NewMockBroker(s.T())
	broker = s.checker.Broker.(*broker2.MockBroker)
	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(true, mockErr)
	s.checker.CheckCollection(1, []bulkimport.ImportJob{s.importMeta.GetJob(context.TODO(), s.jobID)})
	s.Equal(internalpb.ImportJobState_Pending, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// SaveImportJob failed
	s.checker.Broker = broker2.NewMockBroker(s.T())
	broker = s.checker.Broker.(*broker2.MockBroker)
	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(false, nil)
	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(mockErr)
	s.checker.CheckCollection(1, []bulkimport.ImportJob{s.importMeta.GetJob(context.TODO(), s.jobID)})
	s.Equal(internalpb.ImportJobState_Pending, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// collection dropped
	s.checker.Broker = broker2.NewMockBroker(s.T())
	broker = s.checker.Broker.(*broker2.MockBroker)
	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(false, nil)
	catalog.ExpectedCalls = nil
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	s.checker.CheckCollection(1, []bulkimport.ImportJob{s.importMeta.GetJob(context.TODO(), s.jobID)})
	s.Equal(internalpb.ImportJobState_Failed, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

func (s *ImportCheckerSuite) TestCheckCollectionDoesNotFailCommittingJob() {
	s.manuallyUpdateJob(s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Committing))
	broker := s.checker.Broker.(*broker2.MockBroker)
	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(false, nil)

	s.checker.CheckCollection(1, []bulkimport.ImportJob{s.importMeta.GetJob(context.TODO(), s.jobID)})

	s.Equal(internalpb.ImportJobState_Committing, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

func TestImportChecker(t *testing.T) {
	suite.Run(t, new(ImportCheckerSuite))
}

func (s *ImportCheckerSuite) TestCheckUncommittedJob_AutoCommitTrue() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)

	// Put the job into Uncommitted state with auto_commit=true (default).
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).State = internalpb.ImportJobState_Uncommitted
		job.(*bulkimport.Job).AutoCommit = true
	})

	commitCalled := false
	s.checker.Hooks.CommitImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		commitCalled = true
		return nil
	}

	s.checker.CheckUncommittedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.True(commitCalled, "commit hook should be called when auto_commit=true")
}

func (s *ImportCheckerSuite) TestCheckUncommittedJob_AutoCommitFalse() {
	// Put the job into Uncommitted state with auto_commit=false.
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).State = internalpb.ImportJobState_Uncommitted
		job.(*bulkimport.Job).AutoCommit = false
	})

	commitCalled := false
	s.checker.Hooks.CommitImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		commitCalled = true
		return nil
	}

	s.checker.CheckUncommittedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.False(commitCalled, "commit hook must NOT be called when auto_commit=false")
	// Job state must remain Uncommitted.
	s.Equal(internalpb.ImportJobState_Uncommitted, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

func (s *ImportCheckerSuite) TestCheckUncommittedJob_NilFn_AutoCommitTrue() {
	// commit hook=nil with auto_commit=true is a programming error; the checker
	// must log an error and return without crashing (no panic in the ticker goroutine).
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).State = internalpb.ImportJobState_Uncommitted
		job.(*bulkimport.Job).AutoCommit = true
	})
	s.checker.Hooks.CommitImport = nil

	s.NotPanics(func() {
		s.checker.CheckUncommittedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	})
	s.Equal(internalpb.ImportJobState_Uncommitted, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

// TestCheckUncommittedJob_RepeatedTicks_Safe verifies that ticker re-entry into
// checkUncommittedJob before the ack callback transitions the job state is safe.
// the commit hook is invoked once per tick; correctness against the resulting
// duplicate broadcasts is guaranteed by the broadcaster's resource-key lock,
// the ack callback's state guard, and HandleCommitVchannel's idempotency.
func (s *ImportCheckerSuite) TestCheckUncommittedJob_RepeatedTicks_Safe() {
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).State = internalpb.ImportJobState_Uncommitted
		job.(*bulkimport.Job).AutoCommit = true
	})

	callCount := 0
	s.checker.Hooks.CommitImport = func(ctx context.Context, job bulkimport.ImportJob) error {
		callCount++
		return nil
	}

	for i := 0; i < 3; i++ {
		s.checker.CheckUncommittedJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	}
	s.Equal(3, callCount, "each tick must call the commit hook; broadcaster handles dedup")
	s.Equal(internalpb.ImportJobState_Uncommitted, s.importMeta.GetJob(context.TODO(), s.jobID).GetState(),
		"state must remain Uncommitted until the ack callback fires")
}

func (s *ImportCheckerSuite) TestCheckCommittingJob_AllVchannelsDone() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)

	// All vchannels committed → expect transition to Completed.
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).State = internalpb.ImportJobState_Committing
		job.(*bulkimport.Job).Vchannels = []string{"ch0"}
		job.(*bulkimport.Job).CommittedVchannels = []string{"ch0"}
	})

	s.checker.CheckCommittingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_Completed, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

func (s *ImportCheckerSuite) TestCheckCommittingJob_Partial() {
	// Only some vchannels committed → job should stay Committing.
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).State = internalpb.ImportJobState_Committing
		job.(*bulkimport.Job).Vchannels = []string{"ch0", "ch1"}
		job.(*bulkimport.Job).CommittedVchannels = []string{"ch0"}
	})

	s.checker.CheckCommittingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_Committing, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

func (s *ImportCheckerSuite) TestCheckPreImporting_EmptyImport_AutoCommitFalse() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)

	// First, advance job to PreImporting by creating pre-import tasks.
	alloc := s.alloc
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	s.checker.CheckPendingJob(context.Background(), s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// Mark all pre-import tasks completed with totalRows == 0 (empty import).
	preimportTasks := s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.PreImportTaskType))
	for _, t := range preimportTasks {
		err := s.importMeta.UpdateTask(context.TODO(), t.GetTaskID(),
			bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed),
			bulkimport.UpdateFileStats([]*datapb.ImportFileStats{{TotalRows: 0}}))
		s.NoError(err)
	}

	// Set auto_commit=false on the job.
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).AutoCommit = false
	})

	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	// The range gate runs before the zero-rows exit: a locally empty ranged job still
	// has to match the peer's ranges, so the first tick parks it in AssigningIDRange.
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// Apply the zero-width ranges the ack callback would deliver, then run the gate tail.
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 0, End: 0}, {Begin: 0, End: 0}, {Begin: 0, End: 0},
	})))
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	// With auto_commit=false, empty import should land in Uncommitted, not Completed.
	s.Equal(internalpb.ImportJobState_Uncommitted, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

func (s *ImportCheckerSuite) TestCheckPreImporting_EmptyImport_AutoCommitTrue() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)

	// First, advance job to PreImporting.
	alloc := s.alloc
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	s.checker.CheckPendingJob(context.Background(), s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// Mark all pre-import tasks completed with totalRows == 0 (empty import).
	preimportTasks := s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.PreImportTaskType))
	for _, t := range preimportTasks {
		err := s.importMeta.UpdateTask(context.TODO(), t.GetTaskID(),
			bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed),
			bulkimport.UpdateFileStats([]*datapb.ImportFileStats{{TotalRows: 0}}))
		s.NoError(err)
	}

	// auto_commit=true (the default), so job should go directly to Completed.
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).AutoCommit = true
	})

	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	// Same gate-before-zero-rows order as the auto_commit=false case.
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 0, End: 0}, {Begin: 0, End: 0}, {Begin: 0, End: 0},
	})))
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	s.Equal(internalpb.ImportJobState_Completed, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
}

// enableGateMocks sets the recurring catalog/allocator expectations the gate
// tests need: preimport task saves (pending -> completed) and open-ended AllocN.
func (s *ImportCheckerSuite) enableGateMocks() {
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	s.alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	}).Maybe() // tests that add tasks manually never reach the allocator
}

// driveToPreImportDone runs checkPendingJob for the given job (creating one
// preimport task per file group) and completes every task with exact per-file
// row counts, reproducing the state the gate observes in production: all
// PreImport tasks completed, TotalRows present in each ImportFileStats.
func (s *ImportCheckerSuite) driveToPreImportDone(jobID int64, rowsByFile map[int64]int64) {
	ctx := context.TODO()
	s.checker.CheckPendingJob(context.Background(), s.importMeta.GetJob(ctx, jobID))
	s.Equal(internalpb.ImportJobState_PreImporting, s.importMeta.GetJob(ctx, jobID).GetState())

	tasks := s.importMeta.GetTaskByJob(ctx, jobID, bulkimport.WithType(bulkimport.PreImportTaskType))
	s.NotEmpty(tasks)
	for _, t := range tasks {
		// Replace the task's fileStats with fresh protos carrying the exact counts,
		// like the datanode report does (also un-aliasing them from job.GetFiles()).
		stats := make([]*datapb.ImportFileStats, 0, len(t.GetFileStats()))
		for _, st := range t.GetFileStats() {
			f := st.GetImportFile()
			stats = append(stats, &datapb.ImportFileStats{
				ImportFile: &internalpb.ImportFile{Id: f.GetId(), Paths: f.GetPaths()},
				TotalRows:  rowsByFile[f.GetId()],
			})
		}
		s.NoError(s.importMeta.UpdateTask(ctx, t.GetTaskID(),
			bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed), bulkimport.UpdateFileStats(stats)))
	}
}

// setupAutoIDPreImportDone flips the suite job's PK to autoID and drives it to
// "all preimport tasks completed" with the given exact per-file row counts
// (keyed by the suite job's fileIDs 1, 2, 3).
func (s *ImportCheckerSuite) setupAutoIDPreImportDone(rowsByFile map[int64]int64) {
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).Schema.Fields[0].AutoID = true
	})
	s.driveToPreImportDone(s.jobID, rowsByFile)
}

// gateTestSchema builds a PK-only schema; autoID toggles the gate predicate.
func gateTestSchema(autoID bool) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
				AutoID:       autoID,
			},
		},
	}
}

func (s *ImportCheckerSuite) TestNeedsIDRanges() {
	cases := []struct {
		name    string
		schema  *schemapb.CollectionSchema
		options []*commonpb.KeyValuePair
		want    bool
	}{
		{"autoID", gateTestSchema(true), nil, true},
		{"non-autoID", gateTestSchema(false), nil, true},
		{
			"autoID backup", gateTestSchema(true),
			[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}},
			false,
		},
		{
			"non-autoID backup", gateTestSchema(false),
			[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}},
			false,
		},
		{
			"autoID backup=false", gateTestSchema(true),
			[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "false"}},
			true,
		},
		{
			"autoID L0", gateTestSchema(true),
			[]*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}},
			false,
		},
		{
			"non-autoID L0", gateTestSchema(false),
			[]*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}},
			false,
		},
		{"no primary key", &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector},
		}}, nil, false},
	}
	for _, tc := range cases {
		job := &bulkimport.Job{ImportJob: &datapb.ImportJob{Schema: tc.schema, Options: tc.options}}
		s.Equal(tc.want, bulkimport.NeedsIDRanges(job), tc.name)
	}
}

// jobIDRangesSet is a nil check, not End>Begin: a zero-row file legitimately
// carries an empty (Begin==End) range that still counts as set.
// A locally empty side must still compare its counts against the peer's ranges. It enters
// the gate like any other ranged job, and once the peer's ranges arrive with rows it fails
// instead of taking the zero-rows exit and committing an empty import.
func (s *ImportCheckerSuite) TestIDRangeGate_ZeroRowsSideFailsOnPeerRanges() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 0, 2: 0, 3: 0})

	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState(),
		"a zero-row ranged job waits for the ranges like any other")

	// The peer counted 100 rows for file 1 and none for the rest.
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 5000, End: 5100},
		{Begin: 5100, End: 5100},
		{Begin: 5100, End: 5100},
	})))

	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Failed, job.GetState())
	s.Contains(job.GetReason(), "local row count 0")
	s.Contains(job.GetReason(), "cross-cluster file divergence")
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))),
		"the job must fail before any Import task is created")
}

// Both sides empty: the ranges are zero-width, the counts match, and the job keeps the
// zero-rows exit (Uncommitted for a 2PC import) instead of creating Import tasks.
func (s *ImportCheckerSuite) TestIDRangeGate_ZeroRowsOnBothSidesProceeds() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 0, 2: 0, 3: 0})

	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 5000, End: 5000},
		{Begin: 5000, End: 5000},
		{Begin: 5000, End: 5000},
	})))

	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Uncommitted, job.GetState(),
		"zero rows on both sides keep the zero-rows exit, now reached through the gate")
	s.Empty(job.GetReason())
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))))
}

// Preimport done, no ranges, primary role (or non-replicating, or role hook
// disabled): the first tick moves the job PreImporting → AssigningIDRange without
// broadcasting; later ticks in AssigningIDRange invoke assignImportIDRange with the
// exact per-file row counts aligned to job.GetFiles() order -- including a zero-row
// file -- under a bounded ctx, and the job stays in AssigningIDRange until the ranges
// are applied.
func (s *ImportCheckerSuite) TestIDRangeGate_PrimaryAssignsWithAlignedFileRows() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	calls := 0
	var gotJobID int64
	var gotFileRows []int64
	var deadlineOK bool
	s.checker.Hooks.AssignImportIDRange = func(ctx context.Context, job bulkimport.ImportJob, fileRows []int64) error {
		calls++
		gotJobID = job.GetJobID()
		gotFileRows = fileRows
		deadline, hasDeadline := ctx.Deadline()
		deadlineOK = hasDeadline && time.Until(deadline) > 0 && time.Until(deadline) <= 10*time.Second
		return nil
	}

	// Tick 1: the transition itself never consults the role nor broadcasts.
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		s.Fail("PreImporting → AssigningIDRange must not consult the replication role")
		return replicateutil.RolePrimary, false, nil
	}
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, calls, "the transition tick must not broadcast")
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
	s.Empty(s.importMeta.GetJob(context.TODO(), s.jobID).GetReason())

	// A nil getReplicationRole hook means "not replicating -> primary" (the
	// feature-disabled default); an explicit primary role -- replicating or not
	// -- takes the same path.
	roles := []struct {
		name string
		set  func()
	}{
		{"nil role hook", func() { s.checker.Hooks.GetReplicationRole = nil }},
		{"not replicating", func() {
			s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
				return replicateutil.RolePrimary, false, nil
			}
		}},
		{"replicating primary", func() {
			s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
				return replicateutil.RolePrimary, true, nil
			}
		}},
	}
	for i, r := range roles {
		r.set()
		s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
		s.Equal(i+1, calls, r.name+": each tick without applied ranges retries the broadcast")
		s.Equal(s.jobID, gotJobID)
		// Aligned with job.GetFiles() order (fileIDs 1,2,3), zero-row file included.
		s.Equal([]int64{100, 0, 200}, gotFileRows, r.name)
		s.True(deadlineOK, r.name+": hook ctx must be bounded (~10s)")

		job := s.importMeta.GetJob(context.TODO(), s.jobID)
		s.Equal(internalpb.ImportJobState_AssigningIDRange, job.GetState(), r.name)
		s.Empty(job.GetReason(), r.name)
		s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))),
			r.name+": no Import task may be created before the ranges are applied")
	}
}

// A secondary never allocates: it waits for the replicated UpdateImport. Once
// the ack callback (simulated here via UpdateJobIDRanges) applies the primary's
// ranges, the next tick passes the gate: Import tasks are created and the
// ranges are stamped onto the task fileStats (ImportTaskV2 meta carries
// IdRange).
func (s *ImportCheckerSuite) TestIDRangeGate_SecondaryWaitsThenProceeds() {
	s.enableGateMocks()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	roleCalls, assignCalls := 0, 0
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		roleCalls++
		return replicateutil.RoleSecondary, true, nil
	}
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	// Tick 1: PreImporting → AssigningIDRange, without consulting the role.
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, roleCalls, "the transition tick must not consult the replication role")
	s.Equal(0, assignCalls)
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// Tick 2: secondary waits -- no allocation, no broadcast, stays AssigningIDRange.
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, roleCalls)
	s.Equal(0, assignCalls, "a secondary must never allocate")
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// Tick 3: still waiting; nothing changes (each tick only logs at Debug).
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, assignCalls)
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))))

	// The replicated UpdateImport ack applies the primary's ranges (what
	// updateImportAckCallback does via UpdateJobIDRanges). Each range is sized to its
	// file's exact row count.
	ranges := []*commonpb.IDRange{
		{Begin: 5000, End: 5100}, // file 1: 100 rows
		{Begin: 5100, End: 5100}, // file 2: zero-row file, empty range
		{Begin: 5100, End: 5300}, // file 3: 200 rows
	}
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges(ranges)))

	// Tick 3: gate passes -> Import tasks created, ranges stamped onto task fileStats.
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, assignCalls, "ranges arrived via replication; no local allocation ever")
	s.Equal(2, roleCalls, "gate satisfied -> role is no longer consulted")

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Importing, job.GetState())

	importTasks := s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))
	s.NotEmpty(importTasks)
	wantByFileID := map[int64]*commonpb.IDRange{1: ranges[0], 2: ranges[1], 3: ranges[2]}
	seen := make(map[int64]bool)
	for _, t := range importTasks {
		for _, stat := range t.GetFileStats() {
			f := stat.GetImportFile()
			want := wantByFileID[f.GetId()]
			s.NotNil(want, "task file %d must belong to the job", f.GetId())
			got := f.GetIdRange()
			s.NotNil(got, "range must be stamped onto ImportTaskV2 meta for file %d", f.GetId())
			s.Equal(want.GetBegin(), got.GetBegin(), "file %d", f.GetId())
			s.Equal(want.GetEnd(), got.GetEnd(), "file %d", f.GetId())
			seen[f.GetId()] = true
		}
	}
	for fileID := range wantByFileID {
		s.True(seen[fileID], "every job file must appear in some Import task")
	}
}

// An indeterminate replication role must NOT allocate -- a secondary that
// allocated would diverge from the primary's authoritative range. No broadcast,
// job waits in AssigningIDRange (reached from PreImporting without consulting the
// role at all).
func (s *ImportCheckerSuite) TestIDRangeGate_IndeterminateRoleWaits() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	assignCalls := 0
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, false, errors.New("balancer not ready")
	}
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(0, assignCalls, "an indeterminate role must never reach allocation")
	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_AssigningIDRange, job.GetState())
	s.Empty(job.GetReason())
}

// ErrNotPrimary (stale role during switchover) is tolerated as "wait"; any
// other error is logged and retried next tick. Neither fails the job nor
// creates Import tasks.
func (s *ImportCheckerSuite) TestIDRangeGate_AssignErrorsAreTransient() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	calls := 0
	hookErr := error(nil)
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		calls++
		return hookErr
	}

	// Reach the waiting state first; the errors below all happen on AssigningIDRange ticks.
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	errCases := []struct {
		name string
		err  error
	}{
		{"ErrNotPrimary tolerated as wait", broadcaster.ErrNotPrimary},
		{"wrapped ErrNotPrimary", errors.Wrap(broadcaster.ErrNotPrimary, "append rejected")},
		{"generic error retried", errors.New("wal unavailable")},
	}
	for _, tc := range errCases {
		hookErr = tc.err
		s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
		job := s.importMeta.GetJob(context.TODO(), s.jobID)
		s.Equal(internalpb.ImportJobState_AssigningIDRange, job.GetState(), tc.name)
		s.Empty(job.GetReason(), tc.name+": a transient broadcast error must not fail the job")
		s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))), tc.name)
	}
	s.Equal(len(errCases), calls, "every tick must retry the broadcast")
}

// An input-class error from the assign hook is permanent: the request content itself
// cannot be ranged (a single file above the per-allocation ceiling), so no retry fixes it.
// The job must fail immediately with the precise reason, instead of retrying every tick
// until the timeout replaces it with a generic message.
func (s *ImportCheckerSuite) TestIDRangeGate_PermanentAssignErrorFailsJob() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	calls := 0
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		calls++
		return merr.WrapErrParameterInvalidMsg(
			"import file 0 holds 5000000000 rows, more than one allocation batch can reserve (max 4294967295); split the file")
	}

	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Failed, job.GetState())
	s.Contains(job.GetReason(), "split the file", "the precise reason must survive")
	s.Equal(1, calls, "a permanent error must not be retried")
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))),
		"no Import task may be created for a failed job")
}

// Backup and L0 jobs do not need per-file ranges: each proceeds straight to
// Importing without the role or assign hooks ever firing.
func (s *ImportCheckerSuite) TestIDRangeGate_ExcludedJobsProceedWithoutHook() {
	s.enableGateMocks()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)

	roleCalls, assignCalls := 0, 0
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		roleCalls++
		return replicateutil.RolePrimary, false, nil
	}
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	variants := []struct {
		name    string
		autoID  bool
		options []*commonpb.KeyValuePair
	}{
		{"backup", true, []*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}}},
		{"L0", true, []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}}},
	}
	for i, v := range variants {
		jobID := int64(900 + i)
		job := &bulkimport.Job{
			ImportJob: &datapb.ImportJob{
				JobID:        jobID,
				CollectionID: 1,
				PartitionIDs: []int64{2},
				Vchannels:    []string{"ch0"},
				State:        internalpb.ImportJobState_Pending,
				TimeoutTs:    1000,
				Schema:       gateTestSchema(v.autoID),
				Options:      v.options,
				Files: []*internalpb.ImportFile{
					{Id: 1, Paths: []string{"a.json"}},
					{Id: 2, Paths: []string{"b.json"}},
				},
			},
		}
		s.NoError(s.importMeta.AddJob(context.TODO(), job))
		s.driveToPreImportDone(jobID, map[int64]int64{1: 10, 2: 20})

		s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), jobID))
		s.Equal(internalpb.ImportJobState_Importing,
			s.importMeta.GetJob(context.TODO(), jobID).GetState(), v.name)
	}
	s.Equal(0, assignCalls, "excluded jobs must never allocate/broadcast ranges")
	s.Equal(0, roleCalls, "excluded jobs must never consult the replication role")
}

// While the version gate is not yet satisfied (ImportEnableIDRangeMsg resolves to
// "false": the default "auto" until the MixCoord confirmator flips it after every node
// reaches the gate version), a ranged job must NOT enter AssigningIDRange or broadcast
// the UpdateImport V2 message. It proceeds straight to Importing with no ranges, so the
// datanode falls back to the legacy local allocator -- the behavior every older streaming
// node understands. This is what prevents the new-type panic during a rolling upgrade.
func (s *ImportCheckerSuite) TestIDRangeGate_VersionGateOffUsesLegacyPath() {
	item := &Params.DataCoordCfg.ImportEnableIDRangeMsg
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	s.enableGateMocks()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)

	roleCalls, assignCalls := 0, 0
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		roleCalls++
		return replicateutil.RolePrimary, false, nil
	}
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	s.setupAutoIDPreImportDone(map[int64]int64{1: 10, 2: 20, 3: 30})
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Importing, job.GetState(),
		"gate off must skip AssigningIDRange and go straight to Importing")
	s.False(bulkimport.JobIDRangesSet(job), "the legacy path must leave every file range nil")
	s.Equal(0, assignCalls, "gate off must never allocate/broadcast ranges")
	s.Equal(0, roleCalls, "gate off must never consult the replication role")
}

// A zero-row autoID job takes the existing empty-import branch before the gate:
// no range is needed and nothing is broadcast, regardless of auto_commit.
// A zero-row ranged job still has to obtain the ranges: they are the only signal of what
// the peer counted, so an empty side that skipped the gate could commit against the peer's
// rows. It takes the zero-rows exit (Uncommitted / Completed) only after the ranges are
// applied and its counts match.
func (s *ImportCheckerSuite) TestIDRangeGate_ZeroRowsStillTakesTheRangeGate() {
	s.enableGateMocks()
	assignCalls := 0
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, false, nil
	}
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	// auto_commit=false -> Uncommitted (2PC surface) once the ranges are in.
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).Schema.Fields[0].AutoID = true
		job.(*bulkimport.Job).AutoCommit = false
	})
	s.driveToPreImportDone(s.jobID, map[int64]int64{1: 0, 2: 0, 3: 0})
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState(),
		"an empty ranged job waits for the ranges like any other")
	// The broadcast is the AssigningIDRange tick, not the transition tick; the job stays
	// parked until the ranges are applied.
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
	s.Equal(1, assignCalls, "the primary broadcasts even for an empty job")
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 5000, End: 5000},
		{Begin: 5000, End: 5000},
		{Begin: 5000, End: 5000},
	})))
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_Uncommitted, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// auto_commit=true -> Completed once the ranges are in.
	jobID := int64(950)
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        jobID,
			CollectionID: 1,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"ch0"},
			State:        internalpb.ImportJobState_Pending,
			TimeoutTs:    1000,
			AutoCommit:   true,
			Schema:       gateTestSchema(true),
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"a.json"}},
			},
		},
	}
	s.NoError(s.importMeta.AddJob(context.TODO(), job))
	s.driveToPreImportDone(jobID, map[int64]int64{1: 0})
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), jobID).GetState())
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), jobID))
	s.NoError(s.importMeta.UpdateJob(context.TODO(), jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{{Begin: 5000, End: 5000}})))
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), jobID))
	s.Equal(internalpb.ImportJobState_Completed, s.importMeta.GetJob(context.TODO(), jobID).GetState())
	s.Equal(2, assignCalls)
}

// A ranged job whose local preimport row count differs from the size of the
// primary's reserved range (cross-cluster file divergence) fails loudly before any
// Import task exists, with both numbers in the reason. The range size IS the
// primary's exact row count, so comparing against it is the whole check. The
// validation fires from checkAssigningIDRangeJob: the job first waits in
// AssigningIDRange, then fails once the divergent ranges are applied.
func (s *ImportCheckerSuite) TestIDRangeGate_RowCountDivergenceFailsJob() {
	s.enableGateMocks()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	// The job must fail before any Import task exists, so this must NOT fire.
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil).Maybe()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	// Tick 1: preimport done, ranges unset → wait in AssigningIDRange.
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	// The primary reserved 150 ids for file 3; this cluster's preimport counted 200.
	// The gate compares the local count against the range size, so this is a divergence.
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 5000, End: 5100}, // file 1: 100 rows
		{Begin: 5100, End: 5100}, // file 2: zero-row
		{Begin: 5100, End: 5250}, // file 3: 150 ids reserved, 200 local rows
	})))

	assignCalls := 0
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	// Tick 2: the divergence check fires from the AssigningIDRange state.
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Failed, job.GetState())
	s.Contains(job.GetReason(), "import file 3")
	s.Contains(job.GetReason(), "local row count 200")
	s.Contains(job.GetReason(), "reserved ID range size 150")
	s.Equal(0, assignCalls, "ranges were applied; the divergence is terminal, not a re-broadcast")
	s.Equal(0, len(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType))),
		"the job must fail before any Import task is created")
}

// A job file without a completed preimport stat at ensureIDRanges time is an
// internal inconsistency: warn and retry next tick -- no panic, no allocation.
// The transition itself only checks task states, so the gap surfaces on the
// AssigningIDRange tick that builds the file-row picture.
func (s *ImportCheckerSuite) TestIDRangeGate_MissingStatWaits() {
	s.enableGateMocks()
	s.manuallyUpdateJob(s.jobID, func(job bulkimport.ImportJob) {
		job.(*bulkimport.Job).Schema.Fields[0].AutoID = true
		job.(*bulkimport.Job).State = internalpb.ImportJobState_PreImporting
	})

	// One completed preimport task covering only files 1 and 2; the job has file 3 too.
	task := &bulkimport.PreImportTask{Tr: timerecord.NewTimeRecorder("preimport task")}
	task.Task.Store(&datapb.PreImportTask{
		JobID:  s.jobID,
		TaskID: 555,
		State:  datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportFileStats{
			{ImportFile: &internalpb.ImportFile{Id: 1, Paths: []string{"a.json"}}, TotalRows: 100},
			{ImportFile: &internalpb.ImportFile{Id: 2, Paths: []string{"b.json"}}, TotalRows: 50},
		},
	})
	s.NoError(s.importMeta.AddTask(context.TODO(), task))

	assignCalls := 0
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	// The lone task is completed, so the transition fires despite the coverage gap.
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
	s.Equal(0, assignCalls, "the transition tick must not allocate")

	s.NotPanics(func() {
		s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	})
	s.Equal(0, assignCalls, "no allocation with an incomplete file-row picture")
	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_AssigningIDRange, job.GetState())
	s.Empty(job.GetReason())
}

// End-to-end on the primary side: the transition tick broadcasts nothing, the
// waiting tick broadcasts once, and once the ack callback's ranges are applied
// (simulated via UpdateJobIDRanges) the job reaches Importing with stamped tasks.
func (s *ImportCheckerSuite) TestIDRangeGate_PrimaryFullTransition() {
	s.enableGateMocks()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})

	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, false, nil
	}
	assignCalls := 0
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}

	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())
	s.Equal(0, assignCalls, "the transition tick must not broadcast")

	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, assignCalls, "the waiting tick broadcasts")
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 5000, End: 5100},
		{Begin: 5100, End: 5100},
		{Begin: 5100, End: 5300},
	})))
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(1, assignCalls, "ranges applied; no further broadcast")

	job := s.importMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(internalpb.ImportJobState_Importing, job.GetState())
	s.NotEmpty(s.importMeta.GetTaskByJob(context.TODO(), s.jobID, bulkimport.WithType(bulkimport.ImportTaskType)))
}

// importMeta reload is state-agnostic, so a job persisted in AssigningIDRange is
// picked up by the new state-machine case: it proceeds when ranges are set and
// waits (secondary) when they are not. Constructing the job directly in
// AssigningIDRange reproduces the post-restart snapshot.
func (s *ImportCheckerSuite) TestIDRangeGate_RestartRecovery() {
	s.enableGateMocks()
	catalog := s.importMeta.(*bulkimport.Meta).Catalog.(*mocks.DataCoordCatalog)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil).Maybe()

	// Recovered with ranges already applied → proceeds to Importing.
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})
	s.NoError(s.importMeta.UpdateJob(context.TODO(), s.jobID, bulkimport.UpdateJobIDRanges([]*commonpb.IDRange{
		{Begin: 5000, End: 5100},
		{Begin: 5100, End: 5100},
		{Begin: 5100, End: 5300},
	})))
	s.manuallyUpdateJob(s.jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_AssigningIDRange))
	s.Equal(internalpb.ImportJobState_AssigningIDRange,
		s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_Importing,
		s.importMeta.GetJob(context.TODO(), s.jobID).GetState(), "a recovered ranged job must proceed")

	// Recovered without ranges (secondary) → keeps waiting, never allocates.
	jobID := int64(960)
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        jobID,
			CollectionID: 1,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"ch0"},
			State:        internalpb.ImportJobState_Pending,
			TimeoutTs:    1000,
			Schema:       gateTestSchema(true),
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"a.json"}},
				{Id: 2, Paths: []string{"b.json"}},
			},
		},
	}
	s.NoError(s.importMeta.AddJob(context.TODO(), job))
	s.driveToPreImportDone(jobID, map[int64]int64{1: 10, 2: 20})
	s.manuallyUpdateJob(jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_AssigningIDRange))

	assignCalls := 0
	s.checker.Hooks.GetReplicationRole = func(context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RoleSecondary, true, nil
	}
	s.checker.Hooks.AssignImportIDRange = func(context.Context, bulkimport.ImportJob, []int64) error {
		assignCalls++
		return nil
	}
	s.checker.CheckAssigningIDRangeJob(s.importMeta.GetJob(context.TODO(), jobID))
	s.Equal(0, assignCalls, "a recovered secondary must never allocate")
	s.Equal(internalpb.ImportJobState_AssigningIDRange,
		s.importMeta.GetJob(context.TODO(), jobID).GetState())
}

// AssigningIDRange reports the end-of-preimport bucket (40), coalesced to the
// Importing display state like PreImporting, so GetImportProgress distinguishes
// "preimport running" (< 40) from "waiting for ID range broadcast/replication".
func (s *ImportCheckerSuite) TestIDRangeGate_AssigningIDRangeProgress() {
	s.enableGateMocks()
	s.setupAutoIDPreImportDone(map[int64]int64{1: 100, 2: 0, 3: 200})
	s.checker.CheckPreImportingJob(s.importMeta.GetJob(context.TODO(), s.jobID))
	s.Equal(internalpb.ImportJobState_AssigningIDRange, s.importMeta.GetJob(context.TODO(), s.jobID).GetState())

	progress, state, _, _, reason := bulkimport.GetJobProgress(context.TODO(), s.jobID, s.importMeta, s.checker.Meta, s.checker.IndexMeta)
	s.Equal(int64(40), progress)
	s.Equal(internalpb.ImportJobState_Importing, state)
	s.Empty(reason)
}

func TestImportCheckerCompaction(t *testing.T) {
	dm := &domainMetas{}

	paramtable.Init()
	Params.Save(Params.DataCoordCfg.ImportCheckIntervalHigh.Key, "1")
	defer Params.Reset(Params.DataCoordCfg.ImportCheckIntervalHigh.Key)
	Params.Save(Params.DataCoordCfg.ImportCheckIntervalLow.Key, "10000")
	defer Params.Reset(Params.DataCoordCfg.ImportCheckIntervalLow.Key)

	// prepare objects
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListSegmentChangeGroups(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListReshardTasks(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasksV3(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSnapshots(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListExternalCollectionRefreshJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListExternalCollectionRefreshTasks(mock.Anything).Return(nil, nil)

	alloc := allocator.NewMockAllocator(t)

	broker := broker2.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(&rootcoordpb.ShowCollectionIDsResponse{}, nil)

	mt, err := meta.NewMeta(context.TODO(), catalog, nil, broker, loadDomainMetas(catalog, nil, dm))
	assert.NoError(t, err)

	importMeta, err := bulkimport.NewImportMeta(context.TODO(), catalog, alloc, mt)
	assert.NoError(t, err)

	cim := compaction.NewMockCompactionInspector(t)
	handler := meta.NewNMockHandler(t)

	checker := bulkimport.NewImportChecker(context.TODO(), mt, dm.indexMeta, broker, alloc, importMeta, cim, handler, nil, nil, bulkimport.ImportCheckerHooks{
		GetReplicationRole: func(context.Context) (replicateutil.Role, bool, error) {
			return replicateutil.RolePrimary, false, nil
		},
		AssignImportIDRange: func(ctx context.Context, job bulkimport.ImportJob, fileRows []int64) error {
			// Mirror the production wiring: the primary allocates one exact range per file
			// and applies it to the job, which is what lets the range gate proceed.
			ranges := make([]*commonpb.IDRange, len(fileRows))
			begin := int64(100000)
			for i, rows := range fileRows {
				ranges[i] = &commonpb.IDRange{Begin: begin, End: begin + rows}
				begin += rows
			}
			return importMeta.UpdateJob(ctx, job.GetJobID(), bulkimport.UpdateJobIDRanges(ranges))
		},
	}).(*bulkimport.Checker)

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1001,
			CollectionID:   1,
			PartitionIDs:   []int64{2},
			ReadyVchannels: []string{"ch0"},
			Vchannels:      []string{"ch0", "ch1"},
			State:          internalpb.ImportJobState_Pending,
			TimeoutTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			CleanupTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			Files: []*internalpb.ImportFile{
				{
					Id:    1,
					Paths: []string{"a.json"},
				},
				{
					Id:    2,
					Paths: []string{"b.json"},
				},
				{
					Id:    3,
					Paths: []string{"c.json"},
				},
			},
		},
	}
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Once()
	err = importMeta.AddJob(context.TODO(), job)
	assert.NoError(t, err)
	jobID := job.GetJobID()

	checker.Meta.AddCollection(&meta.CollectionInfo{ID: job.GetCollectionID()})
	// start check
	go checker.Start()

	// sleep 1.5s and ready the job, go to pending stats
	time.Sleep(1500 * time.Millisecond)
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Once()
	job2 := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1001,
			CollectionID:   1,
			PartitionIDs:   []int64{2},
			ReadyVchannels: []string{"ch1"},
			Vchannels:      []string{"ch0", "ch1"},
			State:          internalpb.ImportJobState_Pending,
			TimeoutTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			CleanupTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			Files: []*internalpb.ImportFile{
				{
					Id:    1,
					Paths: []string{"a.json"},
				},
				{
					Id:    2,
					Paths: []string{"b.json"},
				},
				{
					Id:    3,
					Paths: []string{"c.json"},
				},
			},
		},
	}
	err = importMeta.AddJob(context.TODO(), job2)
	assert.NoError(t, err)
	mlog.Info(context.TODO(), "job ready")

	// check pending
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	}).Maybe()
	alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil).Maybe()
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil).Twice()
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Once()
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		preimportTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
		taskLen := len(preimportTasks)
		mlog.Info(context.TODO(), "job pre-importing", mlog.Any("taskLen", taskLen), mlog.Any("jobState", job.GetState()))
		return taskLen == 2 && job.GetState() == internalpb.ImportJobState_PreImporting
	}, 5*time.Second, 500*time.Millisecond)
	mlog.Info(context.TODO(), "job pre-importing")

	// check pre-importing
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil).Once()
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil).Twice()
	// The gate writes the job three times here: the AssigningIDRange transition, the ranges
	// the assign hook applies, and the Importing transition.
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	preimportTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.PreImportTaskType))
	// Complete every preimport task with one exact count per file, carrying the file id like
	// the datanode report does: the range gate needs a row count per job file.
	for _, pt := range preimportTasks {
		stats := make([]*datapb.ImportFileStats, 0, len(pt.GetFileStats()))
		for _, st := range pt.GetFileStats() {
			stats = append(stats, &datapb.ImportFileStats{
				ImportFile: &internalpb.ImportFile{Id: st.GetImportFile().GetId(), Paths: st.GetImportFile().GetPaths()},
				TotalRows:  100,
			})
		}
		err := importMeta.UpdateTask(context.TODO(), pt.GetTaskID(),
			bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed), bulkimport.UpdateFileStats(stats))
		assert.NoError(t, err)
	}
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		importTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
		return len(importTasks) == 1 && job.GetState() == internalpb.ImportJobState_Importing
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job importing")

	// check importing
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	// AlterSegments was previously driven by unsetSegmentImporting (removed in 2PC);
	// the remaining segment writes in this flow may or may not hit it.
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveChannelCheckpoint(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	// Maybe, not Once: the open-ended SaveImportJob expectation set for the pre-importing
	// gate window matches every later call first, so a later Once() would never be consumed.
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil).Once()
	importTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), bulkimport.WithType(bulkimport.ImportTaskType))
	targetSegmentIDs := make([]int64, 0)
	for _, it := range importTasks {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            rand.Int63(),
				State:         commonpb.SegmentState_Flushed,
				IsImporting:   true,
				InsertChannel: "ch0",
			},
		}
		err := checker.Meta.AddSegment(context.Background(), segment)
		assert.NoError(t, err)
		targetSegmentID := rand.Int63()
		err = importMeta.UpdateTask(context.TODO(), it.GetTaskID(), bulkimport.UpdateState(datapb.ImportTaskStateV2_Completed),
			bulkimport.UpdateSegmentIDs([]int64{segment.GetID()}), bulkimport.UpdateStatsSegmentIDs([]int64{targetSegmentID}))
		assert.NoError(t, err)
		targetSegmentIDs = append(targetSegmentIDs, targetSegmentID)
		err = checker.Meta.UpdateChannelCheckpoint(context.TODO(), segment.GetInsertChannel(), &msgpb.MsgPosition{MsgID: []byte{0}})
		assert.NoError(t, err)
	}
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		return job.GetState() == internalpb.ImportJobState_Sorting
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job stats")

	// check stats
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	for _, targetSegmentID := range targetSegmentIDs {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            targetSegmentID,
				State:         commonpb.SegmentState_Flushed,
				IsImporting:   true,
				InsertChannel: "ch0",
				IsSorted:      true,
			},
		}
		err := checker.Meta.AddSegment(context.Background(), segment)
		assert.NoError(t, err)
	}
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		return job.GetState() == internalpb.ImportJobState_IndexBuilding
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job index building")

	// check index building → Uncommitted (2PC: no longer transitions directly to Completed;
	// the test does not wire up a CommitImport broadcaster, so the job stops at Uncommitted).
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Maybe()
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		return job.GetState() == internalpb.ImportJobState_Uncommitted
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job uncommitted (awaiting CommitImport WAL fence)")
}
