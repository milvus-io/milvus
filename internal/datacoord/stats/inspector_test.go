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

package stats

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type statsInspectorSuite struct {
	suite.Suite

	ctx       context.Context
	cancel    context.CancelFunc
	mt        *meta.Meta
	stm       *StatsTaskMeta
	alloc     *allocator.MockAllocator
	catalog   *mocks.DataCoordCatalog
	cluster   session.Cluster
	scheduler task.GlobalScheduler
	inspector *Inspector
}

type mockeyStatsSchedulerTarget struct {
	task.GlobalScheduler
}

func Test_statsInspectorSuite(t *testing.T) {
	suite.Run(t, new(statsInspectorSuite))
}

func (s *statsInspectorSuite) SetupTest() {
	s.ctx, s.cancel = context.WithCancel(context.Background())

	Params.Save(Params.DataCoordCfg.TaskCheckInterval.Key, "1")
	Params.Save(Params.DataCoordCfg.GCInterval.Key, "1")

	s.alloc = allocator.NewMockAllocator(s.T())
	var idCounter int64 = 1000
	s.alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(ctx context.Context) (int64, error) {
		idCounter++
		return idCounter, nil
	}).Maybe()

	s.catalog = mocks.NewDataCoordCatalog(s.T())
	s.catalog.EXPECT().SaveStatsTask(mock.Anything, mock.Anything).Return(nil).Maybe()
	s.catalog.EXPECT().DropStatsTask(mock.Anything, mock.Anything).Return(nil).Maybe()
	s.catalog.EXPECT().ListStatsTasks(mock.Anything).Return([]*indexpb.StatsTask{}, nil).Maybe()

	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(1, &meta.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  100,
					Name:     "pk",
					DataType: schemapb.DataType_Int64,
				},
				{
					FieldID:  101,
					Name:     "var",
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key: "enable_match", Value: "true",
						},
						{
							Key: "enable_analyzer", Value: "true",
						},
					},
				},
			},
		},
	})
	collections.Insert(2, &meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       200,
					Name:          "pk",
					DataType:      schemapb.DataType_Int64,
					ExternalField: "pk_col",
				},
				{
					FieldID:       201,
					Name:          "var",
					DataType:      schemapb.DataType_VarChar,
					ExternalField: "var_col",
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key: "enable_match", Value: "true",
						},
						{
							Key: "enable_analyzer", Value: "true",
						},
					},
				},
				{
					FieldID:       202,
					Name:          "json",
					DataType:      schemapb.DataType_JSON,
					ExternalField: "json_col",
				},
			},
		},
	})

	s.stm = &StatsTaskMeta{
		ctx:             s.ctx,
		catalog:         s.catalog,
		keyLock:         lock.NewKeyLock[UniqueID](),
		tasks:           typeutil.NewConcurrentMap[UniqueID, *indexpb.StatsTask](),
		segmentID2Tasks: typeutil.NewConcurrentMap[string, *indexpb.StatsTask](),
	}

	s.mt = &meta.Meta{
		Collections: collections,
		Segments: &meta.SegmentsInfo{
			Segments: map[UniqueID]*meta.SegmentInfo{
				10: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:           10,
						CollectionID: 1,
						PartitionID:  2,
						IsSorted:     false,
						State:        commonpb.SegmentState_Flushed,
						NumOfRows:    1000,
						MaxRowNum:    2000,
						Level:        2,
					},
				},
				20: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:           20,
						CollectionID: 1,
						PartitionID:  2,
						IsSorted:     true,
						State:        commonpb.SegmentState_Flushed,
						NumOfRows:    1000,
						MaxRowNum:    2000,
						Level:        2,
					},
				},
				30: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:           30,
						CollectionID: 1,
						PartitionID:  2,
						State:        commonpb.SegmentState_Flushing,
						NumOfRows:    1000,
						MaxRowNum:    2000,
						Level:        2,
					},
				},
			},
			SecondaryIndexes: meta.SegmentInfoIndexes{
				Coll2Segments: map[UniqueID]map[UniqueID]*meta.SegmentInfo{
					1: {
						10: {
							SegmentInfo: &datapb.SegmentInfo{
								ID:           10,
								CollectionID: 1,
								PartitionID:  2,
								IsSorted:     false,
								State:        commonpb.SegmentState_Flushed,
								NumOfRows:    1000,
								MaxRowNum:    2000,
								Level:        2,
							},
						},
						20: {
							SegmentInfo: &datapb.SegmentInfo{
								ID:           20,
								CollectionID: 1,
								PartitionID:  2,
								IsSorted:     true,
								State:        commonpb.SegmentState_Flushed,
								NumOfRows:    1000,
								MaxRowNum:    2000,
								Level:        2,
							},
						},
						30: {
							SegmentInfo: &datapb.SegmentInfo{
								ID:           30,
								CollectionID: 1,
								PartitionID:  2,
								State:        commonpb.SegmentState_Flushing,
								NumOfRows:    1000,
								MaxRowNum:    2000,
								Level:        2,
							},
						},
					},
				},
				Channel2Segments: map[string]map[UniqueID]*meta.SegmentInfo{},
			},
		},
	}
	s.cluster = session.NewMockCluster(s.T())

	gs := task.NewMockGlobalScheduler(s.T())
	gs.EXPECT().Enqueue(mock.Anything).Return().Maybe()
	gs.EXPECT().AbortAndRemoveTask(mock.Anything).Return().Maybe()
	gs.EXPECT().GetPendingTaskCount(taskcommon.Stats).Return(0).Maybe()
	s.scheduler = gs

	s.inspector = NewStatsInspector(
		s.ctx,
		s.mt,
		s.stm,
		s.scheduler,
		s.alloc,
		nil,
		nil,
		index.NewIndexEngineVersionManager(),
	)
}

func (s *statsInspectorSuite) TearDownTest() {
	s.cancel()
}

func (s *statsInspectorSuite) putExternalSegment(segmentID UniqueID, sorted bool, storageVersion int64, manifestPath string) {
	s.mt.Segments.SetSegment(segmentID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segmentID,
			CollectionID:   2,
			PartitionID:    3,
			InsertChannel:  "by-dev-rootcoord-dml-channel",
			IsSorted:       sorted,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      1000,
			MaxRowNum:      2000,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storageVersion,
			ManifestPath:   manifestPath,
		},
	})
}

func (s *statsInspectorSuite) putExternalStatsTask(taskID, segmentID UniqueID, subJobType indexpb.StatsSubJob) {
	s.stm.tasks.Insert(taskID, &indexpb.StatsTask{
		CollectionID: 2,
		TaskID:       taskID,
		SegmentID:    segmentID,
		SubJobType:   subJobType,
		State:        indexpb.JobState_JobStateInProgress,
	})
}

func (s *statsInspectorSuite) TestStart() {
	s.inspector.Start()
	time.Sleep(10 * time.Millisecond) // Give goroutines some time to start

	s.inspector.Stop()
	s.False(s.inspector.ctx.Done() == nil, "Context should be canceled")
}

func (s *statsInspectorSuite) TestTriggerTextStatsTaskFileResourcesByMode() {
	resources := []*internalpb.FileResourceInfo{
		{Id: 7, Name: "dict", Path: "dict.jieba"},
	}
	collection := s.mt.GetCollection(1)
	collection.Schema.FileResourceIds = []int64{7}
	resourceBroker := broker.NewMockBroker(s.T())
	resourceBroker.EXPECT().GetFileResources(mock.Anything, int64(7)).Return(resources, nil).Once()
	s.mt.Broker = resourceBroker

	for _, testCase := range []struct {
		name            string
		mode            string
		expectResources bool
	}{
		{name: "ref", mode: "ref", expectResources: true},
		{name: "sync", mode: "sync", expectResources: false},
	} {
		s.Run(testCase.name, func() {
			paramtable.Get().Save(Params.CommonCfg.DNFileResourceMode.Key, testCase.mode)
			s.T().Cleanup(func() {
				paramtable.Get().Reset(Params.CommonCfg.DNFileResourceMode.Key)
			})
			s.stm.tasks = typeutil.NewConcurrentMap[int64, *indexpb.StatsTask]()
			s.stm.segmentID2Tasks = typeutil.NewConcurrentMap[string, *indexpb.StatsTask]()

			s.inspector.triggerTextStatsTask()

			task := s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob)
			s.Require().NotNil(task)
			if testCase.expectResources {
				s.Equal(resources, task.GetFileResources())
			} else {
				s.Empty(task.GetFileResources())
			}
		})
	}
}

func (s *statsInspectorSuite) TestSubmitStatsTask() {
	// Test submitting a valid stats task
	err := s.inspector.SubmitStatsTask(10, 10, indexpb.StatsSubJob_Sort, true, nil)
	s.NoError(err)

	// Test submitting a task for non-existent segment
	err = s.inspector.SubmitStatsTask(999, 999, indexpb.StatsSubJob_Sort, true, nil)
	s.Error(err)
	s.True(errors.Is(err, merr.ErrSegmentNotFound), "Error should be ErrSegmentNotFound")

	// Duplicate tasks are skipped before checking the scheduler or allocating a task ID.
	s.inspector.scheduler = task.NewMockGlobalScheduler(s.T())
	s.inspector.allocator = allocator.NewMockAllocator(s.T())
	err = s.inspector.SubmitStatsTask(10, 10, indexpb.StatsSubJob_Sort, true, nil)
	s.NoError(err)
}

func (s *statsInspectorSuite) TestSubmitStatsTaskPendingLimit() {
	pendingTaskLimit := Params.DataCoordCfg.StatsTaskPendingLimit.GetAsInt()

	s.Run("allow at limit", func() {
		scheduler := task.NewMockGlobalScheduler(s.T())
		scheduler.EXPECT().GetPendingTaskCount(taskcommon.Stats).Return(pendingTaskLimit).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()
		s.inspector.scheduler = scheduler

		err := s.inspector.SubmitStatsTask(20, 20, indexpb.StatsSubJob_TextIndexJob, true, nil)
		s.NoError(err)
		s.NotNil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob))
	})

	s.Run("skip over limit", func() {
		scheduler := task.NewMockGlobalScheduler(s.T())
		scheduler.EXPECT().GetPendingTaskCount(taskcommon.Stats).Return(pendingTaskLimit + 1).Once()
		s.inspector.scheduler = scheduler
		// A strict allocator asserts the admission check runs before task ID allocation.
		s.inspector.allocator = allocator.NewMockAllocator(s.T())

		err := s.inspector.SubmitStatsTask(10, 10, indexpb.StatsSubJob_TextIndexJob, true, nil)
		s.NoError(err)
		s.Nil(s.stm.GetStatsTaskBySegmentID(10, indexpb.StatsSubJob_TextIndexJob))
	})
}

// A segment whose task is already in meta must be dropped by the segment
// selector, so a repeated tick never reaches SubmitStatsTask at all. Asserting
// on side effects (no ID allocated, nothing enqueued) would not prove this:
// SubmitStatsTask's own duplicate guard produces exactly the same side effects,
// so the assertion has to be on whether SubmitStatsTask is called.
func (s *statsInspectorSuite) TestTriggerTextStatsTaskSkipsSubmittedSegments() {
	submitted := make([]UniqueID, 0)
	mockSubmit := mockey.Mock((*Inspector).SubmitStatsTask).To(
		func(_ *Inspector, originSegmentID, _ int64, _ indexpb.StatsSubJob, _ bool, _ []*internalpb.FileResourceInfo) error {
			submitted = append(submitted, originSegmentID)
			return nil
		}).Build()
	defer mockSubmit.UnPatch()

	// Without a task in meta the segment is a candidate.
	s.inspector.triggerTextStatsTask()
	s.Equal([]UniqueID{20}, submitted)

	// Once the task is recorded the selector must drop the segment.
	s.NoError(s.stm.AddStatsTask(&indexpb.StatsTask{
		CollectionID: 1,
		TaskID:       1001,
		SegmentID:    20,
		SubJobType:   indexpb.StatsSubJob_TextIndexJob,
	}))
	submitted = submitted[:0]
	s.inspector.triggerTextStatsTask()
	s.Empty(submitted)
}

// The sub-jobs share one admission budget, so the trigger that runs first wins
// it. Consecutive rounds must not give the same sub-job first claim.
func (s *statsInspectorSuite) TestTriggerStatsTasksAlternatesSubJobOrder() {
	s.putExternalSegment(220, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/220", 1))

	order := make([]indexpb.StatsSubJob, 0)
	mockSubmit := mockey.Mock((*Inspector).SubmitStatsTask).To(
		func(_ *Inspector, _, _ int64, subJobType indexpb.StatsSubJob, _ bool, _ []*internalpb.FileResourceInfo) error {
			order = append(order, subJobType)
			return nil
		}).Build()
	defer mockSubmit.UnPatch()

	// Both sub-jobs have candidates, so the first entry is the one that would
	// have claimed the budget had it been exhausted.
	s.inspector.triggerStatsTasks(0)
	s.Require().NotEmpty(order)
	s.Equal(indexpb.StatsSubJob_TextIndexJob, order[0])
	s.Contains(order, indexpb.StatsSubJob_JsonKeyIndexJob)

	order = order[:0]
	s.inspector.triggerStatsTasks(1)
	s.Require().NotEmpty(order)
	s.Equal(indexpb.StatsSubJob_JsonKeyIndexJob, order[0])
	s.Contains(order, indexpb.StatsSubJob_TextIndexJob)
}

// jsonShreddingTriggerCount is deprecated, but 0 used to disable JSON key index
// submission outright and must keep doing so instead of silently turning
// shredding back on after an upgrade.
func (s *statsInspectorSuite) TestTriggerJSONKeyIndexStatsTaskHonorsDeprecatedZero() {
	segmentID := UniqueID(230)
	s.putExternalSegment(segmentID, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/230", 1))

	// Sanity check: the segment is a candidate while the deprecated key is unset.
	s.inspector.triggerJSONKeyIndexStatsTask()
	s.NotNil(s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.NoError(s.stm.DropStatsTask(s.ctx,
		s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob).GetTaskID()))

	Params.Save(Params.DataCoordCfg.JSONStatsTriggerCount.Key, "0")
	defer Params.Reset(Params.DataCoordCfg.JSONStatsTriggerCount.Key)
	s.inspector.allocator = allocator.NewMockAllocator(s.T())

	s.inspector.triggerJSONKeyIndexStatsTask()
	s.Nil(s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob))
}

// Every trigger loop must give up as soon as the scheduler is backlogged instead
// of walking the remaining collections. The call count is what proves it: the
// text and JSON loops each ask once for the first collection they look at and
// then return, while the BM25 loop returns before asking because BM25 is not
// docked yet. Walking on (continue) would ask once per collection instead.
func (s *statsInspectorSuite) TestTriggerStatsTaskStopsWhenSchedulerBacklogged() {
	scheduler := task.NewMockGlobalScheduler(s.T())
	scheduler.EXPECT().GetPendingTaskCount(taskcommon.Stats).
		Return(Params.DataCoordCfg.StatsTaskPendingLimit.GetAsInt() + 1).Times(2)
	s.inspector.scheduler = scheduler
	s.inspector.allocator = allocator.NewMockAllocator(s.T())

	s.putExternalSegment(210, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/210", 1))

	s.inspector.triggerTextStatsTask()
	s.inspector.triggerJSONKeyIndexStatsTask()
	s.inspector.triggerBM25StatsTask()

	s.Nil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob))
	s.Nil(s.stm.GetStatsTaskBySegmentID(210, indexpb.StatsSubJob_JsonKeyIndexJob))
}

// The loop keeps submitting while the pending count is at the limit and stops on
// the first segment that would exceed it, mid-collection.
func (s *statsInspectorSuite) TestTriggerJSONKeyIndexStatsTaskStopsAtPendingLimit() {
	Params.Save(Params.DataCoordCfg.StatsTaskPendingLimit.Key, "1")
	defer Params.Reset(Params.DataCoordCfg.StatsTaskPendingLimit.Key)

	segmentIDs := []UniqueID{301, 302, 303, 304}
	for _, segmentID := range segmentIDs {
		s.putExternalSegment(segmentID, false, storage.StorageV3,
			packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/2/3/%d", segmentID), 1))
	}

	pending := 0
	scheduler := task.NewMockGlobalScheduler(s.T())
	scheduler.EXPECT().GetPendingTaskCount(taskcommon.Stats).RunAndReturn(func(taskcommon.Type) int { return pending })
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(_ task.Task) { pending++ }).Return()
	s.inspector.scheduler = scheduler

	s.inspector.triggerJSONKeyIndexStatsTask()

	// pending 0 -> allowed, 1 -> allowed (== limit), 2 -> skipped (> limit).
	submitted := 0
	for _, segmentID := range segmentIDs {
		if s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob) != nil {
			submitted++
		}
	}
	s.Equal(2, submitted)
	s.Equal(2, pending)
}

func (s *statsInspectorSuite) TestSubmitStatsTaskSkipExternalCollection() {
	segmentID := UniqueID(200)
	s.putExternalSegment(segmentID, true, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/200", 1))

	err := s.inspector.SubmitStatsTask(segmentID, segmentID, indexpb.StatsSubJob_Sort, true, nil)
	s.NoError(err)
	sortTask := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_Sort)
	s.Nil(sortTask)

	err = s.inspector.SubmitStatsTask(segmentID, segmentID, indexpb.StatsSubJob_TextIndexJob, true, nil)
	s.NoError(err)
	textTask := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_TextIndexJob)
	s.NotNil(textTask)

	err = s.inspector.SubmitStatsTask(segmentID, segmentID, indexpb.StatsSubJob_JsonKeyIndexJob, true, nil)
	s.NoError(err)
	jsonTask := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob)
	s.NotNil(jsonTask)
}

func (s *statsInspectorSuite) TestSubmitStatsTaskSkipExternalJSONWithoutV3Manifest() {
	segmentID := UniqueID(205)
	s.putExternalSegment(segmentID, true, storage.StorageV2, "")

	err := s.inspector.SubmitStatsTask(segmentID, segmentID, indexpb.StatsSubJob_JsonKeyIndexJob, true, nil)
	s.NoError(err)
	jsonTask := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob)
	s.Nil(jsonTask)
}

func (s *statsInspectorSuite) TestTriggerJSONKeyIndexStatsTaskExternalCollectionUnsortedV3() {
	segmentID := UniqueID(201)
	s.putExternalSegment(segmentID, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/201", 1))

	s.inspector.triggerJSONKeyIndexStatsTask()

	jsonTask := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob)
	s.NotNil(jsonTask)
}

func (s *statsInspectorSuite) TestTriggerJSONKeyIndexStatsTaskExternalCollectionSkipsInvalidManifestSegments() {
	testCases := []struct {
		name           string
		segmentID      UniqueID
		storageVersion int64
		manifestPath   string
	}{
		{
			name:           "v3_empty_manifest",
			segmentID:      206,
			storageVersion: storage.StorageV3,
		},
		{
			name:           "v2_with_manifest",
			segmentID:      207,
			storageVersion: storage.StorageV2,
			manifestPath:   packed.MarshalManifestPath("files/insert_log/2/3/207", 1),
		},
	}

	for _, testCase := range testCases {
		testCase := testCase
		s.Run(testCase.name, func() {
			s.putExternalSegment(testCase.segmentID, false, testCase.storageVersion, testCase.manifestPath)

			s.inspector.triggerJSONKeyIndexStatsTask()

			jsonTask := s.stm.GetStatsTaskBySegmentID(testCase.segmentID, indexpb.StatsSubJob_JsonKeyIndexJob)
			s.Nil(jsonTask)
		})
	}
}

func (s *statsInspectorSuite) TestGetStatsTask() {
	// Set up mock task
	s.stm.tasks.Insert(1002, &indexpb.StatsTask{
		TaskID:     1002,
		SegmentID:  10,
		SubJobType: indexpb.StatsSubJob_Sort,
		State:      indexpb.JobState_JobStateInProgress,
	})
	s.stm.segmentID2Tasks.Insert("10-Sort", &indexpb.StatsTask{
		TaskID:     1002,
		SegmentID:  10,
		SubJobType: indexpb.StatsSubJob_Sort,
		State:      indexpb.JobState_JobStateInProgress,
	})

	// Test retrieving task
	task := s.inspector.GetStatsTask(10, indexpb.StatsSubJob_Sort)
	s.NotNil(task)
	s.Equal(int64(1002), task.TaskID)
	s.Equal(indexpb.JobState_JobStateInProgress, task.State)
}

func (s *statsInspectorSuite) TestDropStatsTask() {
	// Set up mock task
	s.stm.tasks.Insert(1003, &indexpb.StatsTask{
		TaskID:     1003,
		SegmentID:  10,
		SubJobType: indexpb.StatsSubJob_Sort,
	})
	s.stm.segmentID2Tasks.Insert("10-Sort", &indexpb.StatsTask{
		TaskID:     1003,
		SegmentID:  10,
		SubJobType: indexpb.StatsSubJob_Sort,
	})

	// Test dropping task
	err := s.inspector.DropStatsTask(10, indexpb.StatsSubJob_Sort)
	s.NoError(err)

	// Test dropping non-existent task
	err = s.inspector.DropStatsTask(999, indexpb.StatsSubJob_Sort)
	s.NoError(err) // Non-existent tasks should return success
}

func (s *statsInspectorSuite) TestTriggerTextStatsTask() {
	// Set up a sorted segment without text index
	segment := s.mt.Segments.Segments[20]
	segment.IsSorted = true
	segment.TextStatsLogs = nil

	// Test triggering text index stats task
	s.inspector.triggerTextStatsTask()

	// Verify task creation
	s.alloc.AssertCalled(s.T(), "AllocID", mock.Anything)
}

func (s *statsInspectorSuite) TestTriggerTextStatsTaskExternalCollection() {
	segmentID := UniqueID(200)
	seg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            segmentID,
			CollectionID:  2,
			PartitionID:   3,
			InsertChannel: "by-dev-rootcoord-dml-channel",
			IsSorted:      false,
			State:         commonpb.SegmentState_Flushed,
			NumOfRows:     1000,
			MaxRowNum:     2000,
			Level:         2,
		},
	}
	s.mt.Segments.Segments[segmentID] = seg
	s.mt.Segments.SecondaryIndexes.Coll2Segments[2] = map[UniqueID]*meta.SegmentInfo{
		segmentID: seg,
	}

	s.inspector.triggerTextStatsTask()

	task := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_TextIndexJob)
	s.NotNil(task)
}

func (s *statsInspectorSuite) TestTriggerBM25StatsTask() {
	// BM25 functionality is disabled in current version
	s.inspector.triggerBM25StatsTask()

	// No tasks should be created
	// Because enableBM25() returns false
}

func (s *statsInspectorSuite) TestTriggerStatsTaskLoop() {
	// Simulate short-term triggerStatsTaskLoop execution
	s.inspector.loopWg.Add(1)
	go s.inspector.triggerStatsTaskLoop()

	// Wait for goroutine to execute
	time.Sleep(1500 * time.Millisecond)

	// Send a segment ID to the channel
	meta.GetStatsTaskChSingleton() <- 10

	// Wait for processing
	time.Sleep(500 * time.Millisecond)

	// Stop the loop
	s.cancel()
	s.inspector.loopWg.Wait()
}

func (s *statsInspectorSuite) TestCleanupStatsTasksLoop() {
	// Simulate short-term cleanupStatsTasksLoop execution
	s.inspector.loopWg.Add(1)
	go s.inspector.cleanupStatsTasksLoop()

	// Wait for GC to execute
	time.Sleep(1500 * time.Millisecond)

	// Stop the loop
	s.cancel()
	s.inspector.loopWg.Wait()
}

func (s *statsInspectorSuite) TestReloadFromMeta() {
	enqueueCount := 0
	scheduler := &mockeyStatsSchedulerTarget{}
	mockEnqueue := mockey.Mock((*mockeyStatsSchedulerTarget).Enqueue).To(
		func(*mockeyStatsSchedulerTarget, task.Task) {
			enqueueCount++
		}).Build()
	defer mockEnqueue.UnPatch()
	s.inspector.scheduler = scheduler

	// Set up some existing tasks
	s.stm.tasks.Insert(1005, &indexpb.StatsTask{
		CollectionID: 1,
		TaskID:       1005,
		SegmentID:    10,
		SubJobType:   indexpb.StatsSubJob_Sort,
		State:        indexpb.JobState_JobStateInProgress,
	})

	// Test reloading
	s.inspector.ReloadFromMeta()
	s.Equal(1, enqueueCount)
}

func (s *statsInspectorSuite) TestReloadFromMetaExternalStatsTask() {
	testCases := []struct {
		name           string
		taskID         UniqueID
		segmentID      UniqueID
		subJobType     indexpb.StatsSubJob
		storageVersion int64
		manifestPath   string
		expectEnqueue  bool
	}{
		{
			name:           "json_v3_manifest",
			taskID:         1006,
			segmentID:      202,
			subJobType:     indexpb.StatsSubJob_JsonKeyIndexJob,
			storageVersion: storage.StorageV3,
			manifestPath:   packed.MarshalManifestPath("files/insert_log/2/3/202", 1),
			expectEnqueue:  true,
		},
		{
			name:           "json_v2_no_manifest",
			taskID:         1009,
			segmentID:      208,
			subJobType:     indexpb.StatsSubJob_JsonKeyIndexJob,
			storageVersion: storage.StorageV2,
			expectEnqueue:  true,
		},
		{
			name:           "json_v3_empty_manifest",
			taskID:         1010,
			segmentID:      209,
			subJobType:     indexpb.StatsSubJob_JsonKeyIndexJob,
			storageVersion: storage.StorageV3,
			expectEnqueue:  true,
		},
		{
			name:          "text",
			taskID:        1008,
			segmentID:     204,
			subJobType:    indexpb.StatsSubJob_TextIndexJob,
			expectEnqueue: true,
		},
		{
			name:           "unsupported_sort",
			taskID:         1007,
			segmentID:      203,
			subJobType:     indexpb.StatsSubJob_Sort,
			storageVersion: storage.StorageV3,
			manifestPath:   packed.MarshalManifestPath("files/insert_log/2/3/203", 1),
			expectEnqueue:  true,
		},
	}

	for _, testCase := range testCases {
		testCase := testCase
		s.Run(testCase.name, func() {
			enqueueCount := 0
			scheduler := &mockeyStatsSchedulerTarget{}
			mockEnqueue := mockey.Mock((*mockeyStatsSchedulerTarget).Enqueue).To(
				func(*mockeyStatsSchedulerTarget, task.Task) {
					enqueueCount++
				}).Build()
			defer mockEnqueue.UnPatch()
			s.inspector.scheduler = scheduler
			s.stm.tasks = typeutil.NewConcurrentMap[UniqueID, *indexpb.StatsTask]()
			s.stm.segmentID2Tasks = typeutil.NewConcurrentMap[string, *indexpb.StatsTask]()
			s.putExternalSegment(testCase.segmentID, false, testCase.storageVersion, testCase.manifestPath)
			s.putExternalStatsTask(testCase.taskID, testCase.segmentID, testCase.subJobType)

			s.inspector.ReloadFromMeta()

			statsTask, ok := s.stm.tasks.Get(testCase.taskID)
			s.True(ok)
			s.False(statsTask.GetCanRecycle())
			if testCase.expectEnqueue {
				s.Equal(1, enqueueCount)
			} else {
				s.Zero(enqueueCount)
			}
		})
	}
}

func (s *statsInspectorSuite) TestNeedDoTextIndex() {
	// Test case when text index is needed
	segment := s.mt.Segments.Segments[20]
	segment.IsSorted = true
	result := meta.NeedDoTextIndex(segment, []int64{101}, false)
	s.True(result, "Segment should need text index")

	// Test case when text index already exists
	segment.TextStatsLogs = map[int64]*datapb.TextIndexStats{
		101: {},
	}
	result = meta.NeedDoTextIndex(segment, []int64{101}, false)
	s.False(result, "Segment should not need text index")

	// Test case with unsorted segment
	segment.IsSorted = false
	result = meta.NeedDoTextIndex(segment, []int64{101}, false)
	s.False(result, "Unsorted segment should not need text index")

	result = meta.NeedDoTextIndex(segment, []int64{101}, true)
	s.False(result, "Segment with existing text index should not need text index")

	segment.TextStatsLogs = nil
	result = meta.NeedDoTextIndex(segment, []int64{101}, true)
	s.True(result, "Unsorted external segment can build text index")

	segment.State = commonpb.SegmentState_Growing
	result = meta.NeedDoTextIndex(segment, []int64{101}, true)
	s.False(result, "Growing segment should not need text index")

	segment.State = commonpb.SegmentState_Flushed
	segment.Level = datapb.SegmentLevel_L0
	result = meta.NeedDoTextIndex(segment, []int64{101}, true)
	s.False(result, "L0 segment should not need text index")

	segment.Level = datapb.SegmentLevel_Legacy
	segment.TextStatsLogs = map[int64]*datapb.TextIndexStats{102: {}}
	result = meta.NeedDoTextIndex(segment, []int64{101}, true)
	s.True(result, "Segment should build missing text index field")
}

func (s *statsInspectorSuite) TestEnableBM25() {
	// Test if BM25 is enabled
	result := s.inspector.enableBM25()
	s.False(result, "BM25 should be disabled by default")
}

func (s *statsInspectorSuite) TestStructTextStatsUseChildFieldID() {
	child := &schemapb.FieldSchema{
		FieldID: 303, Name: "reviews[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.EnableMatchKey, Value: "true"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.ArrayTextMatchKey, Value: "true"},
			{Key: common.StructSubFieldAddedKey, Value: "true"},
		},
	}
	schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{
		{Name: "reviews", FieldID: 302, Fields: []*schemapb.FieldSchema{child}},
	}}
	s.Equal([]int64{303}, statsTaskFieldIDs(schema, indexpb.StatsSubJob_TextIndexJob))
}

func (s *statsInspectorSuite) TestNoRawDataBuildsStatsUntilFrozen() {
	const (
		noRawCollID = UniqueID(88)
		noRawSegID  = UniqueID(8801)
		ordCollID   = UniqueID(89)
	)
	baseFields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, Nullable: true, ExternalField: "pk"},
		{
			FieldID: 101, Name: "caption", DataType: schemapb.DataType_VarChar, Nullable: true, ExternalField: "caption",
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "128"},
				{Key: common.EnableMatchKey, Value: "true"},
				{Key: common.EnableAnalyzerKey, Value: "true"},
			},
		},
		{FieldID: 102, Name: "payload", DataType: schemapb.DataType_JSON, Nullable: true, ExternalField: "payload"},
	}
	noRawColl := &meta.CollectionInfo{
		ID: noRawCollID,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://bucket/prefix/",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields:         baseFields,
			Properties:     []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		},
	}
	ordColl := &meta.CollectionInfo{
		ID: ordCollID,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://bucket/prefix/",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields:         baseFields,
		},
	}

	s.mt.AddCollection(noRawColl)
	s.mt.AddCollection(ordColl)
	seg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             noRawSegID,
			CollectionID:   noRawCollID,
			PartitionID:    1,
			NumOfRows:      100,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "manifest.json",
		},
	}
	s.mt.Segments.SetSegment(noRawSegID, seg)

	const ordinarySegmentID = 8901
	ordinary := seg.Clone()
	ordinary.ID = ordinarySegmentID
	ordinary.CollectionID = ordCollID
	s.mt.Segments.SetSegment(ordinarySegmentID, ordinary)
	s.inspector.triggerTextStatsTask()
	s.inspector.triggerJSONKeyIndexStatsTask()
	s.NotNil(s.stm.GetStatsTaskBySegmentID(ordinarySegmentID, indexpb.StatsSubJob_TextIndexJob))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(ordinarySegmentID, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(noRawSegID, indexpb.StatsSubJob_TextIndexJob))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(noRawSegID, indexpb.StatsSubJob_JsonKeyIndexJob))

	s.NoError(s.inspector.SubmitStatsTask(noRawSegID, noRawSegID, indexpb.StatsSubJob_JsonKeyIndexJob, true, nil))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(noRawSegID, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.NoError(s.inspector.SubmitStatsTask(noRawSegID, noRawSegID, indexpb.StatsSubJob_TextIndexJob, true, nil))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(noRawSegID, indexpb.StatsSubJob_TextIndexJob))

	// Frozen no-raw-data collections must skip both automatic discovery and explicit
	// submission for ALL stats sub-jobs because external Parquet may be deleted.
	const (
		frozenCollID = UniqueID(90)
		frozenSegID  = UniqueID(9001)
	)
	frozenColl := &meta.CollectionInfo{
		ID: frozenCollID,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://bucket/prefix/",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields:         baseFields,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
				{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
			},
		},
	}
	s.mt.AddCollection(frozenColl)
	frozenSeg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             frozenSegID,
			CollectionID:   frozenCollID,
			PartitionID:    1,
			NumOfRows:      100,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "manifest.json",
		},
	}
	s.mt.Segments.SetSegment(frozenSegID, frozenSeg)

	s.inspector.triggerTextStatsTask()
	s.inspector.triggerJSONKeyIndexStatsTask()
	s.NoError(s.inspector.SubmitStatsTask(frozenSegID, frozenSegID, indexpb.StatsSubJob_TextIndexJob, true, nil))
	s.NoError(s.inspector.SubmitStatsTask(frozenSegID, frozenSegID, indexpb.StatsSubJob_JsonKeyIndexJob, true, nil))
	s.Nil(s.stm.GetStatsTaskBySegmentID(frozenSegID, indexpb.StatsSubJob_TextIndexJob))
	s.Nil(s.stm.GetStatsTaskBySegmentID(frozenSegID, indexpb.StatsSubJob_JsonKeyIndexJob))

	// During an active applied frozen refresh whose schema matches, text and JSON
	// stats discovery and submission are permitted again.
	s.mt.FrozenRefreshBuildReady = func(collectionID int64, _ *schemapb.CollectionSchema) bool {
		return collectionID == frozenCollID
	}
	defer func() { s.mt.FrozenRefreshBuildReady = nil }()

	s.inspector.triggerTextStatsTask()
	s.inspector.triggerJSONKeyIndexStatsTask()
	s.NotNil(s.stm.GetStatsTaskBySegmentID(frozenSegID, indexpb.StatsSubJob_TextIndexJob))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(frozenSegID, indexpb.StatsSubJob_JsonKeyIndexJob))
}
