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
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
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
	catalog   *mocks.GenericCatalog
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

	s.catalog = mocks.NewGenericCatalog(s.T())
	s.catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.StatsTaskType)).Return(nil).Maybe()
	s.catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.StatsTaskType)).Return(nil).Maybe()
	s.catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*indexpb.StatsTask{}), nil).Maybe()

	store := metacache.NewMetaStore(nil)
	store.PutCollection(&meta.CollectionInfo{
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
	store.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       200,
					Name:          "pk",
					DataType:      schemapb.DataType_Int64,
					Nullable:      true,
					ExternalField: "pk_col",
				},
				{
					FieldID:       201,
					Name:          "var",
					DataType:      schemapb.DataType_VarChar,
					Nullable:      true,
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
					Nullable:      true,
					ExternalField: "json_col",
				},
			},
		},
	})

	s.mt = &meta.Meta{
		MetaStore: store,
		Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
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
		}),
	}
	s.stm = &StatsTaskMeta{
		ctx:             s.ctx,
		catalog:         s.catalog,
		keyLock:         lock.NewKeyLock[UniqueID](),
		tasks:           typeutil.NewConcurrentMap[UniqueID, *indexpb.StatsTask](),
		segmentID2Tasks: typeutil.NewConcurrentMap[string, *indexpb.StatsTask](),
	}
	s.cluster = session.NewMockCluster(s.T())

	gs := task.NewMockGlobalScheduler(s.T())
	gs.EXPECT().Enqueue(mock.Anything).Return().Maybe()
	gs.EXPECT().AbortAndRemoveTask(mock.Anything).Return().Maybe()
	gs.EXPECT().GetPendingTaskCount(taskcommon.Stats).Return(0).Maybe()
	s.scheduler = gs

	s.inspector = NewStatsInspector(
		s.ctx,
		make(chan int64, 1),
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

// processSegments runs one notification round over the given segments.
func (s *statsInspectorSuite) processSegments(segIDs ...UniqueID) {
	s.inspector.notifyStatsSegments(segIDs...)
	s.inspector.processStatsSegments(s.ctx, false)
}

func (s *statsInspectorSuite) TestStart() {
	s.inspector.Start()
	time.Sleep(10 * time.Millisecond) // Give goroutines some time to start

	s.inspector.Stop()
	s.False(s.inspector.ctx.Done() == nil, "Context should be canceled")
}

func (s *statsInspectorSuite) TestProcessTextStatsFileResourcesByMode() {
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

			s.processSegments(20)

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

// A failed file resource lookup or task submission keeps the segment for the
// ticker instead of dropping it or retrying it on every notification.
func (s *statsInspectorSuite) TestProcessStatsSegmentsRequeuesFailures() {
	s.Run("file resources", func() {
		paramtable.Get().Save(Params.CommonCfg.DNFileResourceMode.Key, "ref")
		defer paramtable.Get().Reset(Params.CommonCfg.DNFileResourceMode.Key)
		collection := s.mt.GetCollection(1)
		collection.Schema.FileResourceIds = []int64{7}
		defer func() { collection.Schema.FileResourceIds = nil }()
		resourceBroker := broker.NewMockBroker(s.T())
		resourceBroker.EXPECT().GetFileResources(mock.Anything, int64(7)).Return(nil, errors.New("mock error")).Once()
		s.mt.Broker = resourceBroker

		s.processSegments(20)

		s.Nil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob))
		s.Empty(s.inspector.popStatsSegments(false))
		s.Equal([]UniqueID{20}, s.inspector.popStatsSegments(true))
	})

	s.Run("submission", func() {
		alloc := allocator.NewMockAllocator(s.T())
		alloc.EXPECT().AllocID(mock.Anything).Return(0, errors.New("mock error")).Once()
		s.inspector.allocator = alloc

		s.processSegments(20)

		s.Nil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob))
		s.Empty(s.inspector.popStatsSegments(false))
		s.Equal([]UniqueID{20}, s.inspector.popStatsSegments(true))
	})
}

// A segment that appears after Start is submitted through its notification
// alone, while the segment the startup scan left pending waits for the ticker:
// the tick and reconcile intervals are far beyond the wait below.
func (s *statsInspectorSuite) TestStartSubmitsNotifiedSegment() {
	meta.DrainStatsBuildChForTest()
	defer meta.DrainStatsBuildChForTest()
	interval := &Params.DataCoordCfg.TaskCheckInterval
	defer interval.SwapTempValue(interval.SwapTempValue("60"))
	s.inspector.Start()
	defer s.inspector.Stop()

	s.mt.Segments.SetSegment(40, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           40,
		CollectionID: 1,
		PartitionID:  2,
		IsSorted:     true,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    1000,
		MaxRowNum:    2000,
		Level:        datapb.SegmentLevel_L1,
	}})
	meta.NotifySegmentStatsBuild(40)

	s.Eventually(func() bool {
		return s.stm.HasStatsTask(40, indexpb.StatsSubJob_TextIndexJob)
	}, 5*time.Second, 10*time.Millisecond)
	s.False(s.stm.HasStatsTask(20, indexpb.StatsSubJob_TextIndexJob))
	s.Equal([]UniqueID{20}, s.inspector.popStatsSegments(true))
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

// A segment whose task is already in meta must not be a candidate, so the
// reconcile scan never re-submits it.
func (s *statsInspectorSuite) TestGetStatsCandidateSegmentsSkipsSubmittedSegments() {
	s.Equal([]UniqueID{20}, s.inspector.getStatsCandidateSegments(s.ctx, s.mt.GetCollection(1)))

	s.NoError(s.stm.AddStatsTask(&indexpb.StatsTask{
		CollectionID: 1,
		TaskID:       1001,
		SegmentID:    20,
		SubJobType:   indexpb.StatsSubJob_TextIndexJob,
	}))
	s.Empty(s.inspector.getStatsCandidateSegments(s.ctx, s.mt.GetCollection(1)))
}

// Both sub-jobs of a segment are submitted in the same round, so a text-index
// backlog cannot starve JSON shredding.
func (s *statsInspectorSuite) TestProcessStatsSegmentsSubmitsBothSubJobs() {
	s.putExternalSegment(220, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/220", 1))

	s.processSegments(220)

	s.NotNil(s.stm.GetStatsTaskBySegmentID(220, indexpb.StatsSubJob_TextIndexJob))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(220, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.Empty(s.inspector.popStatsSegments(true))
}

func (s *statsInspectorSuite) TestPKIndexedFlushSubmitsTextAndJSONStats() {
	collection := s.mt.GetCollection(1)
	collection.Schema.Fields[0].IsPrimaryKey = true
	collection.Schema.Fields = append(collection.Schema.Fields, &schemapb.FieldSchema{
		FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON,
	})

	// Segment 10 is an unsorted L1 segment. One notification must suffice.
	s.processSegments(10)

	s.NotNil(s.stm.GetStatsTaskBySegmentID(10, indexpb.StatsSubJob_TextIndexJob))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(10, indexpb.StatsSubJob_JsonKeyIndexJob))
}

// jsonShreddingTriggerCount is deprecated, but 0 used to disable JSON key index
// submission outright and must keep doing so instead of silently turning
// shredding back on after an upgrade.
func (s *statsInspectorSuite) TestProcessJSONStatsHonorsDeprecatedZero() {
	segmentID := UniqueID(230)
	s.putExternalSegment(segmentID, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/230", 1))

	Params.Save(Params.DataCoordCfg.JSONStatsTriggerCount.Key, "0")
	defer Params.Reset(Params.DataCoordCfg.JSONStatsTriggerCount.Key)
	s.processSegments(segmentID)
	s.Nil(s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob))

	// Sanity check: the segment is a candidate again once the deprecated key is unset.
	Params.Reset(Params.DataCoordCfg.JSONStatsTriggerCount.Key)
	s.Contains(s.inspector.getStatsCandidateSegments(s.ctx, s.mt.GetCollection(2)), segmentID)
}

// A backlogged scheduler ends the round at the first segment that would need a
// task, instead of checking every remaining one, and keeps all of them pending.
// The single admission check is what proves it.
func (s *statsInspectorSuite) TestProcessStatsSegmentsStopsWhenSchedulerBacklogged() {
	scheduler := task.NewMockGlobalScheduler(s.T())
	scheduler.EXPECT().GetPendingTaskCount(taskcommon.Stats).
		Return(Params.DataCoordCfg.StatsTaskPendingLimit.GetAsInt() + 1).Once()
	s.inspector.scheduler = scheduler
	s.inspector.allocator = allocator.NewMockAllocator(s.T())

	s.putExternalSegment(210, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/210", 1))

	s.processSegments(20, 210)

	s.Nil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob))
	s.Nil(s.stm.GetStatsTaskBySegmentID(210, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.Empty(s.inspector.popStatsSegments(false), "a deferred segment must not ride on notifications")
	s.ElementsMatch([]UniqueID{20, 210}, s.inspector.popStatsSegments(true))
}

// The round keeps submitting while the pending count is at the limit and stops
// on the first task that would exceed it; the unprocessed segments stay pending.
func (s *statsInspectorSuite) TestProcessStatsSegmentsStopsAtPendingLimit() {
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

	s.processSegments(segmentIDs...)

	// pending 0 -> allowed, 1 -> allowed (== limit), 2 -> skipped (> limit).
	s.Equal(2, pending)
	s.Equal(2, s.stm.tasks.Len())
	s.Len(s.inspector.popStatsSegments(true), 3)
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

func (s *statsInspectorSuite) TestProcessJSONStatsExternalCollectionUnsortedV3() {
	segmentID := UniqueID(201)
	s.putExternalSegment(segmentID, false, storage.StorageV3, packed.MarshalManifestPath("files/insert_log/2/3/201", 1))

	s.processSegments(segmentID)

	jsonTask := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob)
	s.NotNil(jsonTask)
}

func (s *statsInspectorSuite) TestProcessJSONStatsExternalCollectionSkipsInvalidManifestSegments() {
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

			s.processSegments(testCase.segmentID)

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

func (s *statsInspectorSuite) TestProcessTextStats() {
	// Set up a sorted segment without text index
	segment := s.mt.Segments.GetSegment(20)
	segment.IsSorted = true
	segment.TextStatsLogs = nil

	s.processSegments(20)

	// Verify task creation
	s.alloc.AssertCalled(s.T(), "AllocID", mock.Anything)
}

func (s *statsInspectorSuite) TestProcessTextStatsExternalCollection() {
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
	s.mt.Segments.SetSegment(segmentID, seg)

	s.processSegments(segmentID)

	task := s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_TextIndexJob)
	s.NotNil(task)
}

// A collection notification makes the loop check every segment of the
// collection, without waiting for the reconcile scan.
func (s *statsInspectorSuite) TestTriggerStatsTaskLoopCollectionNotify() {
	s.inspector.loopWg.Add(1)
	go s.inspector.triggerStatsTaskLoop()

	meta.NotifyCollectionStatsBuild(s.inspector.notifyStatsChan, 1)

	s.Eventually(func() bool {
		return s.stm.HasStatsTask(20, indexpb.StatsSubJob_TextIndexJob)
	}, 5*time.Second, 10*time.Millisecond)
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

func (s *statsInspectorSuite) TestReloadFromMetaEstimatesPerSubJobType() {
	// A recovered manifest-backed V3 segment carries no FieldBinlog arrays
	// (the catalog does not persist them), so recovered stats tasks keep the
	// Stats-derived whole segment size — doubled for the json key index job —
	// and recovery must not resolve collections through the handler
	// (rootcoord).
	const (
		collectionID = UniqueID(5)
		segmentID    = UniqueID(50)
		pkFieldID    = int64(500)
		jsonFieldID  = int64(501)
		numRows      = int64(1000)
		segmentSize  = int64(2 * 1024 * 1024 * 1024)
	)

	s.mt.AddCollection(&meta.CollectionInfo{
		ID: collectionID,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields: []*schemapb.FieldSchema{
				{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64, Nullable: true, ExternalField: "pk_col"},
				{FieldID: jsonFieldID, Name: "json", DataType: schemapb.DataType_JSON, Nullable: true, ExternalField: "json_col"},
			},
		},
	})
	// no GetCollection expectation: any handler resolution fails the test
	s.inspector.handler = meta.NewNMockHandler(s.T())

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segmentID,
			CollectionID:   collectionID,
			PartitionID:    3,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      numRows,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("files/insert_log/5/3/50", 1),
			Stats:          &datapb.Statistics{InsertBinlogSize: segmentSize},
		},
	}
	s.mt.Segments.SetSegment(segmentID, segment)

	for taskID, subJobType := range map[UniqueID]indexpb.StatsSubJob{
		2001: indexpb.StatsSubJob_JsonKeyIndexJob,
		2002: indexpb.StatsSubJob_Sort,
	} {
		s.stm.tasks.Insert(taskID, &indexpb.StatsTask{
			CollectionID: collectionID,
			TaskID:       taskID,
			SegmentID:    segmentID,
			SubJobType:   subJobType,
			State:        indexpb.JobState_JobStateInProgress,
		})
	}

	slots := make(map[indexpb.StatsSubJob]int64)
	scheduler := task.NewMockGlobalScheduler(s.T())
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		st := t.(*StatsTask)
		slots[st.GetSubJobType()] = t.GetTaskSlot()
	}).Return()
	s.inspector.scheduler = scheduler

	s.inspector.ReloadFromMeta()

	// without binlogs to attribute, the json key index task keeps the whole
	// segment size doubled, and the sort task the whole segment size
	s.Equal(ctask.CalculateStatsTaskSlot(segmentSize*2), slots[indexpb.StatsSubJob_JsonKeyIndexJob])
	s.Equal(ctask.CalculateStatsTaskSlot(segmentSize), slots[indexpb.StatsSubJob_Sort])
}

func (s *statsInspectorSuite) TestReloadFromMetaSkipsCollectionResolutionWithoutProjection() {
	// Recovery reads collections from the local meta cache only; it must never
	// resolve one through the handler (rootcoord), whose cache-miss retries
	// would block Start().
	// no GetCollection expectation: any resolution attempt fails the test
	handler := meta.NewNMockHandler(s.T())
	s.inspector.handler = handler

	s.stm.tasks.Insert(1005, &indexpb.StatsTask{
		CollectionID: 1,
		TaskID:       1005,
		SegmentID:    10,
		SubJobType:   indexpb.StatsSubJob_Sort,
		State:        indexpb.JobState_JobStateInProgress,
	})

	slots := make([]int64, 0, 1)
	scheduler := task.NewMockGlobalScheduler(s.T())
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		slots = append(slots, t.GetTaskSlot())
	}).Return()
	s.inspector.scheduler = scheduler

	s.inspector.ReloadFromMeta()

	s.Require().Len(slots, 1)
	segment := s.mt.GetHealthySegment(s.ctx, 10)
	s.Equal(ctask.CalculateStatsTaskSlot(s.inspector.estimateStatsTaskSize(nil, segment, indexpb.StatsSubJob_Sort)), slots[0])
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
	segment := s.mt.Segments.GetSegment(20)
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

func (s *statsInspectorSuite) TestStatsTaskFieldIDs() {
	// collection 2 declares one json field (202) and one match enabled varchar
	// (201) among a pk.
	coll := s.mt.GetCollection(2)
	s.Equal([]int64{202}, statsTaskFieldIDs(coll.Schema, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.Equal([]int64{201}, statsTaskFieldIDs(coll.Schema, indexpb.StatsSubJob_TextIndexJob))
	// a sort task reads every column
	s.Nil(statsTaskFieldIDs(coll.Schema, indexpb.StatsSubJob_Sort))

	// collection 1 has no json field at all.
	coll = s.mt.GetCollection(1)
	s.Empty(statsTaskFieldIDs(coll.Schema, indexpb.StatsSubJob_JsonKeyIndexJob))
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
	s.Equal([]int64{303}, getStatsFields(&meta.CollectionInfo{Schema: schema}).text)
}

func (s *statsInspectorSuite) TestGetCollectionWithoutMeta() {
	inspector := &Inspector{}
	s.Nil(inspector.getCollection(1))
	s.False(inspector.isExternalCollection(1))
}

func (s *statsInspectorSuite) TestEstimateStatsTaskSize() {
	const (
		collectionID = UniqueID(4)
		numRows      = int64(1000)
		pkFieldID    = int64(300)
		textFieldID  = int64(301)
		jsonFieldID  = int64(302)
		wholeRowSize = int64(100 * 1024 * 1024)
	)

	// an internal storage v3 collection whose short columns share one column
	// group: the non-nullable pk is exact and deductible from the group budget
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64},
			{
				FieldID:  textFieldID,
				Name:     "var",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "1024"},
					{Key: "enable_match", Value: "true"},
					{Key: "enable_analyzer", Value: "true"},
				},
			},
			{FieldID: jsonFieldID, Name: "json", DataType: schemapb.DataType_JSON},
		},
	}
	s.mt.AddCollection(&meta.CollectionInfo{ID: collectionID, Schema: schema})

	perRecord := func(field *schemapb.FieldSchema) int64 {
		size, err := typeutil.EstimateSizePerRecord(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{field},
		})
		s.NoError(err)
		return int64(size)
	}
	pkSize := perRecord(schema.Fields[0])
	// both variable width columns of the group, only used to assert the
	// estimation is not the raw schema guess
	schemaGuess := perRecord(schema.Fields[1]) + perRecord(schema.Fields[2])
	// bytes the two variable width columns really take in total
	residualBytes := wholeRowSize - pkSize*numRows
	s.Greater(residualBytes, schemaGuess*numRows)

	newSegment := func(collID UniqueID) *meta.SegmentInfo {
		return &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             30,
				CollectionID:   collID,
				NumOfRows:      numRows,
				StorageVersion: storage.StorageV3,
				ManifestPath:   "manifest.json",
				// external segments report one synthetic column group holding
				// every column at once
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID:     0,
						ChildFields: []int64{pkFieldID, textFieldID, jsonFieldID},
						Binlogs: []*datapb.Binlog{
							{EntriesNum: numRows, LogSize: wholeRowSize, MemorySize: wholeRowSize},
						},
					},
				},
			},
		}
	}

	s.Run("sort job reads the whole segment", func() {
		segment := newSegment(collectionID)
		s.Equal(segment.GetSegmentSize(), s.inspector.estimateStatsTaskSize(s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_Sort))
	})

	s.Run("json job drops the fixed width columns of the group", func() {
		// the json column is charged the whole measured residual of the group,
		// i.e. everything but the pk, doubled for the index it writes
		segment := newSegment(collectionID)
		expected := residualBytes * 2
		s.Equal(expected, s.inspector.estimateStatsTaskSize(s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_JsonKeyIndexJob))
		s.Less(expected, segment.GetSegmentSize()*2)
	})

	s.Run("text job is not doubled", func() {
		segment := newSegment(collectionID)
		expected := residualBytes
		s.Equal(expected, s.inspector.estimateStatsTaskSize(s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_TextIndexJob))
		s.Less(expected, segment.GetSegmentSize())
	})

	s.Run("storage v2 falls back to the whole segment", func() {
		segment := newSegment(collectionID)
		segment.StorageVersion = storage.StorageV2
		segment.ManifestPath = ""
		s.Equal(segment.GetSegmentSize()*2, s.inspector.estimateStatsTaskSize(
			s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_JsonKeyIndexJob))
	})

	s.Run("collection without the indexed column falls back to segment size", func() {
		segment := newSegment(1)
		s.Equal(segment.GetSegmentSize()*2, s.inspector.estimateStatsTaskSize(s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_JsonKeyIndexJob))
	})

	s.Run("unresolvable collection falls back to segment size", func() {
		segment := newSegment(999)
		s.Equal(segment.GetSegmentSize()*2, s.inspector.estimateStatsTaskSize(s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_JsonKeyIndexJob))
	})

	s.Run("segment without the field binlog falls back to segment size", func() {
		segment := newSegment(collectionID)
		segment.Binlogs[0].ChildFields = []int64{pkFieldID}
		s.Equal(segment.GetSegmentSize()*2, s.inspector.estimateStatsTaskSize(s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_JsonKeyIndexJob))
	})

	s.Run("non milvus-table external collection keeps the whole segment", func() {
		// The only schema shape production can produce for a non milvus-table
		// external collection: source and spec both set, every user field
		// nullable (Pass 2 of NormalizeAndValidateExternalCollectionSchema).
		// With nothing exact to deduct, a variable length target column is
		// charged the whole synthetic group, i.e. the pre-attribution size.
		const externalCollID = UniqueID(7)
		externalSchema := &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields: []*schemapb.FieldSchema{
				{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64, Nullable: true, ExternalField: "pk_col"},
				{
					FieldID:       textFieldID,
					Name:          "var",
					DataType:      schemapb.DataType_VarChar,
					Nullable:      true,
					ExternalField: "var_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "1024"},
						{Key: "enable_match", Value: "true"},
						{Key: "enable_analyzer", Value: "true"},
					},
				},
				{FieldID: jsonFieldID, Name: "json", DataType: schemapb.DataType_JSON, Nullable: true, ExternalField: "json_col"},
			},
		}
		s.mt.AddCollection(&meta.CollectionInfo{ID: externalCollID, Schema: externalSchema})

		segment := newSegment(externalCollID)
		s.Equal(wholeRowSize, s.inspector.estimateStatsTaskSize(
			s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_TextIndexJob))
		s.Equal(wholeRowSize*2, s.inspector.estimateStatsTaskSize(
			s.mt.GetCollection(segment.GetCollectionID()), segment, indexpb.StatsSubJob_JsonKeyIndexJob))
	})
}

func (s *statsInspectorSuite) TestUnsortedStatsConvergeWhenSortingDisabled() {
	previous := Params.DataCoordCfg.EnableSortCompaction.SwapTempValue("false")
	defer Params.DataCoordCfg.EnableSortCompaction.SwapTempValue(previous)
	collection := s.mt.GetCollection(1)
	collection.Schema.Fields = append(collection.Schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON})
	for _, segment := range s.mt.Segments.GetSegments() {
		clone := segment.Clone()
		clone.IsSorted = false
		s.mt.Segments.SetSegment(clone.GetID(), clone)
	}
	s.NotContains(s.inspector.getStatsCandidateSegments(s.ctx, collection), UniqueID(20))
	s.Nil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob), "group-less scheduling remains unchanged")
	s.Nil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_JsonKeyIndexJob))
	staged := s.mt.Segments.GetSegment(20).Clone()
	staged.IsInvisible = true
	s.mt.Segments.SetSegment(20, staged)
	s.mt.Catalog = s.catalog
	s.catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Once()
	s.Require().NoError(s.mt.AddSegmentChangeGroup(s.ctx, &model.SegmentChangeGroup{GroupID: 1, CollectionID: 1, State: model.SegmentChangeStateStaged, NewSegmentIDs: []int64{20}}))
	s.Contains(s.inspector.getStatsCandidateSegments(s.ctx, collection), UniqueID(20))
	s.processSegments(20)
	s.NotNil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_TextIndexJob), "required text stats must have a producer when sort is disabled")
	s.NotNil(s.stm.GetStatsTaskBySegmentID(20, indexpb.StatsSubJob_JsonKeyIndexJob), "required JSON-key stats must also converge")
}

func (s *statsInspectorSuite) TestNoRawDataSkipsStatsTasks() {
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

	// Ordinary external collections still collect text/json stats fields.
	ordFields := getStatsFields(ordColl)
	s.Equal([]int64{101}, ordFields.text)
	s.Equal([]int64{102}, ordFields.json)

	// Unfrozen no-raw-data collections schedule both TextIndexJob and
	// JsonKeyIndexJob during the mutable build phase (enforced at Freeze).
	noRawFields := getStatsFields(noRawColl)
	s.True(noRawFields.external)
	s.Equal([]int64{101}, noRawFields.text)
	s.Equal([]int64{102}, noRawFields.json)
	s.Equal([]int64{noRawSegID}, s.inspector.getStatsCandidateSegments(s.ctx, noRawColl))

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

	frozenFields := getStatsFields(frozenColl)
	s.True(frozenFields.external)
	s.Empty(frozenFields.text)
	s.Empty(frozenFields.json)
	s.Empty(s.inspector.getStatsCandidateSegments(s.ctx, frozenColl))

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

	activeFields := s.inspector.getStatsFields(frozenColl)
	s.Equal([]UniqueID{101}, activeFields.text)
	s.Equal([]UniqueID{102}, activeFields.json)
	s.Equal([]UniqueID{frozenSegID}, s.inspector.getStatsCandidateSegments(s.ctx, frozenColl))
	s.NoError(s.inspector.SubmitStatsTask(frozenSegID, frozenSegID, indexpb.StatsSubJob_TextIndexJob, true, nil))
	s.NotNil(s.stm.GetStatsTaskBySegmentID(frozenSegID, indexpb.StatsSubJob_TextIndexJob))
}
