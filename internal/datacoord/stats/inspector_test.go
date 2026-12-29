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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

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
	internalmocks "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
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
	var recoveringDuringEnqueue bool
	var recoveryTaskType taskcommon.Type
	scheduler := &recoveryStatsScheduler{
		MockGlobalScheduler: task.NewMockGlobalScheduler(s.T()),
	}
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		enqueueCount++
		recoveringDuringEnqueue = scheduler.recovering
		recoveryTaskType = scheduler.taskType
	}).Return().Once()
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
	s.True(recoveringDuringEnqueue, "ReloadFromMeta must hold RecoveryGate while enqueueing")
	s.Equal(taskcommon.Stats, recoveryTaskType)
	s.False(scheduler.recovering, "ReloadFromMeta must release RecoveryGate before returning")
}

func (s *statsInspectorSuite) TestReloadFromMetaReconcilesBoundInitTask() {
	enqueued := make(map[int64]*StatsTask)
	scheduler := &recoveryStatsScheduler{
		MockGlobalScheduler: task.NewMockGlobalScheduler(s.T()),
	}
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		st := t.(*StatsTask)
		enqueued[st.GetTaskID()] = st
	}).Return().Twice()
	s.inspector.scheduler = scheduler

	// Task 1006: Init with NodeID=0 (never bound to a worker) stays Init.
	s.stm.tasks.Insert(1006, &indexpb.StatsTask{
		CollectionID: 1,
		TaskID:       1006,
		SegmentID:    10,
		NodeID:       0,
		SubJobType:   indexpb.StatsSubJob_TextIndexJob,
		State:        indexpb.JobState_JobStateInit,
	})
	// Task 1007: Init with NodeID=77 (UpdateVersion persisted before crash /
	// unconfirmed DropStats) must be promoted to InProgress so the scheduler
	// reconciles against node 77 instead of dispatching a duplicate to node 88.
	s.stm.tasks.Insert(1007, &indexpb.StatsTask{
		CollectionID: 1,
		TaskID:       1007,
		SegmentID:    20,
		NodeID:       77,
		SubJobType:   indexpb.StatsSubJob_TextIndexJob,
		State:        indexpb.JobState_JobStateInit,
	})

	s.inspector.ReloadFromMeta()
	s.Require().Len(enqueued, 2)
	s.Equal(indexpb.JobState_JobStateInit, enqueued[1006].GetState())
	s.Equal(int64(0), enqueued[1006].GetNodeID())
	s.False(enqueued[1006].hadAmbiguousPublish.Load(), "unbound Init task has never published")
	s.Equal(indexpb.JobState_JobStateInProgress, enqueued[1007].GetState())
	s.Equal(int64(77), enqueued[1007].GetNodeID())
	s.True(enqueued[1007].hadAmbiguousPublish.Load(), "recovered InProgress task must assume prior incarnation may have issued an ambiguous publish")
}

type recoveryStatsScheduler struct {
	*task.MockGlobalScheduler
	recovering bool
	taskType   taskcommon.Type
}

func (s *recoveryStatsScheduler) BeginRecovery(taskType taskcommon.Type) func() {
	s.recovering = true
	s.taskType = taskType
	return func() { s.recovering = false }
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

func (s *statsInspectorSuite) TestTwoLevelBackpressureWithRealScheduler() {
	pt := paramtable.Get()
	origScheduleInterval := pt.DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
	defer pt.DataCoordCfg.TaskScheduleInterval.SwapTempValue(origScheduleInterval)
	origInProgress := pt.DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue("2")
	defer pt.DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue(origInProgress)
	origPending := pt.DataCoordCfg.StatsTaskPendingLimit.SwapTempValue("2")
	defer pt.DataCoordCfg.StatsTaskPendingLimit.SwapTempValue(origPending)

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(s.mt.GetCollection(1), nil).Maybe()
	s.inspector.handler = handler
	s.alloc.EXPECT().AllocN(mock.Anything).Return(int64(1), int64(100), nil).Maybe()

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {AvailableSlots: 100},
	}).Maybe()

	var mu sync.Mutex
	activeOnWorker := map[int64]struct{}{9001: {}, 9002: {}}
	var dispatchedCount atomic.Int32
	var newTaskPolls atomic.Int32
	cluster.EXPECT().CreateStats(int64(1), mock.Anything, mock.Anything).RunAndReturn(
		func(_ int64, req *workerpb.CreateStatsRequest, _ taskcommon.Resource) error {
			mu.Lock()
			activeOnWorker[req.GetTaskID()] = struct{}{}
			mu.Unlock()
			dispatchedCount.Add(1)
			return nil
		}).Maybe()
	cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).RunAndReturn(
		func(_ int64, req *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
			mu.Lock()
			defer mu.Unlock()
			results := make([]*workerpb.StatsResult, 0, len(req.GetTaskIDs()))
			for _, id := range req.GetTaskIDs() {
				if _, ok := activeOnWorker[id]; ok {
					results = append(results, &workerpb.StatsResult{
						TaskID: id,
						State:  indexpb.JobState_JobStateInProgress,
					})
					if id != 9001 && id != 9002 {
						newTaskPolls.Add(1)
					}
				}
			}
			return &workerpb.StatsResults{Results: results}, nil
		}).Maybe()

	sched := task.NewGlobalTaskScheduler(s.ctx, cluster)
	s.inspector.scheduler = sched

	// Seed 2 healthy segments and 2 already-running InProgress stats tasks so
	// the scheduler is at its InProgress cap (2) with real worker slots free.
	for _, id := range []int64{9001, 9002} {
		s.mt.Segments.SetSegment(id, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           id,
				CollectionID: 1,
				PartitionID:  2,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     true,
				NumOfRows:    100,
				MaxRowNum:    2000,
				Level:        datapb.SegmentLevel_L2,
			},
		})
		st := &indexpb.StatsTask{
			CollectionID: 1,
			SegmentID:    id,
			TaskID:       id,
			NodeID:       1,
			State:        indexpb.JobState_JobStateInProgress,
			SubJobType:   indexpb.StatsSubJob_TextIndexJob,
		}
		s.stm.tasks.Insert(id, st)
	}
	s.inspector.ReloadFromMeta()
	sched.Start()
	defer sched.Stop()

	// Create 6 candidate segments needing text stats.
	segIDs := make([]UniqueID, 0, 6)
	for i := int64(500); i < 506; i++ {
		seg := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           i,
				CollectionID: 1,
				PartitionID:  2,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     true,
				NumOfRows:    100,
				MaxRowNum:    2000,
				Level:        datapb.SegmentLevel_L2,
			},
		}
		s.mt.Segments.SetSegment(i, seg)
		segIDs = append(segIDs, i)
	}

	s.processSegments(segIDs...)

	// Even with the real scheduler running and 100 free worker slots, the cap
	// holds new tasks in pending so StatsTaskPendingLimit=2 stops etcd Init
	// writes at 3 pending tasks (strict > check).
	s.Never(func() bool {
		return dispatchedCount.Load() > 0
	}, 60*time.Millisecond, 5*time.Millisecond, "capped scheduler must not dispatch while InProgress is at cap")
	s.Equal(3, sched.GetPendingTaskCount(taskcommon.Stats))
	s.Equal(2+3, len(s.stm.GetAllTasks()), "inspector must stop persisting Init tasks once pending hits limit")
	s.False(s.inspector.canSubmitStatsTask(indexpb.StatsSubJob_TextIndexJob))

	// Releasing one InProgress task lets the running scheduler dispatch one
	// waiting stats task and re-opens inspector admission. Verify the dispatched
	// task survives real QueryStats polling without being reset to Init.
	sched.RemoveTask(9001)
	s.Eventually(func() bool {
		return dispatchedCount.Load() == 1 &&
			newTaskPolls.Load() >= 2 &&
			sched.GetPendingTaskCount(taskcommon.Stats) == 2
	}, 3*time.Second, 10*time.Millisecond, "releasing an InProgress slot must dispatch one pending stats task and keep it InProgress across multiple polling rounds")
	s.Never(func() bool {
		return dispatchedCount.Load() != 1 || sched.GetPendingTaskCount(taskcommon.Stats) != 2
	}, 60*time.Millisecond, 5*time.Millisecond, "cap must remain enforced at 1 newly dispatched + 1 existing running task")
	s.True(s.inspector.canSubmitStatsTask(indexpb.StatsSubJob_TextIndexJob))
}

func (s *statsInspectorSuite) TestDeferredReconcile_Cap1RecoveredAndFirstTimeout() {
	for _, tc := range []struct {
		name               string
		firstRoundTimeout  bool
		recoveredAmbiguous bool
	}{
		{name: "recovered_InProgress_persistent_permanent_releases_cap1_and_finishes_on_round5", recoveredAmbiguous: true},
		{name: "first_round_timeout_then_permanent_releases_cap1_and_finishes_on_round5", firstRoundTimeout: true},
	} {
		s.Run(tc.name, func() {
			origLimit := paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue("1")
			defer paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue(origLimit)
			origSchedInterval := paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
			defer paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue(origSchedInterval)

			root := s.T().TempDir()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
			s.mt.ChunkManager = cm
			s.mt.Catalog = s.catalog
			s.alloc.EXPECT().AllocN(mock.Anything).Return(int64(1), int64(100), nil).Maybe()

			extCollID := int64(9200)
			if tc.firstRoundTimeout {
				extCollID = 9201
			}
			extSchema := &schemapb.CollectionSchema{
				ExternalSource: "s3://external",
				ExternalSpec:   `{"format":"parquet"}`,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 500, Name: "json", DataType: schemapb.DataType_JSON, ExternalField: "col_json"},
				},
			}
			s.Require().True(typeutil.IsExternalCollection(extSchema))
			s.mt.AddCollection(&meta.CollectionInfo{ID: extCollID, Schema: extSchema})

			segAID := int64(901)
			segBID := int64(902)
			taskAID := int64(9101)
			taskBID := int64(9102)
			if tc.firstRoundTimeout {
				segAID, segBID = 903, 904
				taskAID, taskBID = 9103, 9104
			}

			baseA := filepath.Join(root, fmt.Sprintf("insert_log/%d/2/%d", extCollID, segAID))
			baseB := filepath.Join(root, fmt.Sprintf("insert_log/%d/2/%d", extCollID, segBID))
			manifestA := packed.MarshalManifestPath(baseA, 1)
			manifestB := packed.MarshalManifestPath(baseB, 1)

			statsDirA := filepath.Join(baseA, "_stats/json_stats.500/shared_key_index")
			s.Require().NoError(os.MkdirAll(statsDirA, 0o755))
			fileA := filepath.Join(statsDirA, "preserved.parquet")
			s.Require().NoError(os.WriteFile(fileA, []byte("keep-me"), 0o600))

			segA := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID: segAID, CollectionID: extCollID, PartitionID: 2,
					State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
					ManifestPath: manifestA, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				},
			}
			segB := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID: segBID, CollectionID: extCollID, PartitionID: 2,
					State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
					ManifestPath: manifestB, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				},
			}
			s.mt.Segments.SetSegment(segAID, segA)
			s.mt.Segments.SetSegment(segBID, segB)

			var commitACount atomic.Int32
			var allowACommit atomic.Bool
			var removeCalls atomic.Int32
			mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifest).To(func(_ *meta.Meta, _ context.Context, c meta.SegmentManifestCommit) error {
				if c.SegmentID == segAID {
					n := commitACount.Add(1)
					if allowACommit.Load() {
						return nil
					}
					if tc.firstRoundTimeout && n == 1 {
						return context.DeadlineExceeded
					}
					return &packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonPermanent}
				}
				return nil
			}).Build()
			defer mockCommit.UnPatch()

			mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(func(_ *storage.LocalChunkManager, _ context.Context, _ string) error {
				removeCalls.Add(1)
				return nil
			}).Build()
			defer mockRemove.UnPatch()

			var createBCount atomic.Int32
			var dropACount atomic.Int32
			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
				1: {AvailableSlots: 100},
			}).Maybe()
			cluster.EXPECT().CreateStats(int64(1), mock.Anything, mock.Anything).RunAndReturn(func(_ int64, req *workerpb.CreateStatsRequest, _ taskcommon.Resource) error {
				if req.GetTaskID() == taskBID {
					createBCount.Add(1)
				}
				return nil
			}).Maybe()
			cluster.EXPECT().DropStats(mock.Anything, mock.Anything).RunAndReturn(func(_ int64, taskID int64) error {
				if taskID == taskAID {
					dropACount.Add(1)
				}
				return nil
			}).Maybe()
			cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).RunAndReturn(
				func(_ int64, req *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
					results := make([]*workerpb.StatsResult, 0, len(req.GetTaskIDs()))
					for _, id := range req.GetTaskIDs() {
						segID, baseM := segAID, manifestA
						if id == taskBID {
							segID, baseM = segBID, manifestB
						}
						results = append(results, &workerpb.StatsResult{
							TaskID: id, State: indexpb.JobState_JobStateFinished,
							CollectionID: extCollID, PartitionID: 2, SegmentID: segID, BaseManifest: baseM,
							JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
								500: {FieldID: 500, BuildID: id, Version: 1, Files: []string{"shared_key_index/preserved.parquet"}},
							},
						})
					}
					return &workerpb.StatsResults{Results: results}, nil
				}).Maybe()

			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, extCollID).Return(&meta.CollectionInfo{ID: extCollID, Schema: extSchema}, nil).Maybe()

			sched := task.NewGlobalTaskScheduler(s.ctx, cluster)
			defer sched.Stop()
			insp := NewStatsInspector(s.ctx, make(chan int64, 1), s.mt, s.stm, sched, s.alloc, handler, nil, s.inspector.ievm)
			sched.Start()

			tAProto := &indexpb.StatsTask{
				CollectionID: extCollID, PartitionID: 2, SegmentID: segAID,
				TaskID: taskAID, Version: 1, NodeID: 1, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			}
			tBProto := &indexpb.StatsTask{
				CollectionID: extCollID, PartitionID: 2, SegmentID: segBID,
				TaskID: taskBID, Version: 0, NodeID: 0, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
				State: indexpb.JobState_JobStateInit, CanRecycle: true,
			}
			s.stm.tasks.Insert(taskAID, proto.Clone(tAProto).(*indexpb.StatsTask))
			s.stm.segmentID2Tasks.Insert(createSecondaryIndexKey(segAID, indexpb.StatsSubJob_JsonKeyIndexJob.String()), proto.Clone(tAProto).(*indexpb.StatsTask))
			s.stm.tasks.Insert(taskBID, proto.Clone(tBProto).(*indexpb.StatsTask))
			s.stm.segmentID2Tasks.Insert(createSecondaryIndexKey(segBID, indexpb.StatsSubJob_JsonKeyIndexJob.String()), proto.Clone(tBProto).(*indexpb.StatsTask))

			stA := newStatsTask(proto.Clone(tAProto).(*indexpb.StatsTask), 1, s.mt, s.stm, handler, s.alloc, s.inspector.ievm)
			stA.ctx = s.ctx
			stA.onDeferReconcile = insp.deferReconcileTask
			if tc.recoveredAmbiguous {
				stA.hadAmbiguousPublish.Store(true)
			}
			stB := newStatsTask(proto.Clone(tBProto).(*indexpb.StatsTask), 1, s.mt, s.stm, handler, s.alloc, s.inspector.ievm)
			stB.ctx = s.ctx
			stB.onDeferReconcile = insp.deferReconcileTask

			sched.Enqueue(stA)
			sched.Enqueue(stB)

			// Task A hands off to deferred reconciler -> releases cap=1 -> healthy Task B dispatches & finishes!
			s.Eventually(func() bool {
				return s.stm.GetStatsTaskState(taskBID) == indexpb.JobState_JobStateFinished
			}, 5*time.Second, 10*time.Millisecond, "healthy segment B must acquire cap=1 slot and complete after task A defers")

			s.Equal(int32(1), createBCount.Load(), "healthy segment B must be dispatched exactly once")
			s.True(insp.hasDeferredReconcile(taskAID), "task A must be held in independent deferred reconciler")
			s.Equal(indexpb.JobState_JobStateInProgress, s.stm.GetStatsTaskState(taskAID), "task A durable state stays InProgress")
			s.True(s.stm.HasStatsTask(segAID, indexpb.StatsSubJob_JsonKeyIndexJob), "segment A must keep HasStatsTask=true to block duplicate submission")
			s.Zero(dropACount.Load(), "worker result for task A must NOT be dropped during handoff")
			s.Zero(removeCalls.Load(), "zero files may be deleted for ambiguous task A")
			_, err := os.Stat(fileA)
			s.NoError(err)

			// Rounds 1..4 in independent reconciler still fail SetJobInfo without touching statsSlots or dropping worker.
			for i := 0; i < 4; i++ {
				insp.processDeferredReconciles(s.ctx)
				s.True(insp.hasDeferredReconcile(taskAID))
				s.Equal(indexpb.JobState_JobStateInProgress, s.stm.GetStatsTaskState(taskAID))
				s.Zero(dropACount.Load())
			}

			// Round 5: publication succeeds -> task A finishes JobStateFinished and drops worker result!
			allowACommit.Store(true)
			insp.processDeferredReconciles(s.ctx)
			s.False(insp.hasDeferredReconcile(taskAID))
			s.Equal(indexpb.JobState_JobStateFinished, s.stm.GetStatsTaskState(taskAID))
			s.Equal(int32(1), dropACount.Load(), "deferred reconciliation must DropStats once task A finishes")
			s.Zero(removeCalls.Load())
			_, err = os.Stat(fileA)
			s.NoError(err)
		})
	}
}

func (s *statsInspectorSuite) TestDeferredReconcile_ExternalV3PermanentUncommitted() {
	for _, subJob := range []indexpb.StatsSubJob{indexpb.StatsSubJob_JsonKeyIndexJob, indexpb.StatsSubJob_TextIndexJob} {
		s.Run(subJob.String(), func() {
			origLimit := paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue("1")
			defer paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue(origLimit)
			origSchedInterval := paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
			defer paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue(origSchedInterval)

			root := s.T().TempDir()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
			s.mt.ChunkManager = cm
			s.mt.Catalog = s.catalog
			s.alloc.EXPECT().AllocN(mock.Anything).Return(int64(1), int64(100), nil).Maybe()

			extCollID := int64(9250) + int64(subJob)
			extSchema := &schemapb.CollectionSchema{
				ExternalSource: "s3://external",
				ExternalSpec:   `{"format":"parquet"}`,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 500, Name: "json", DataType: schemapb.DataType_JSON, ExternalField: "col_json"},
					{FieldID: 501, Name: "txt", DataType: schemapb.DataType_VarChar, ExternalField: "col_txt"},
				},
			}
			s.Require().True(typeutil.IsExternalCollection(extSchema))
			s.mt.AddCollection(&meta.CollectionInfo{ID: extCollID, Schema: extSchema})

			segAID := int64(950) + int64(subJob)*10
			segBID := segAID + 1
			taskAID := int64(92500) + int64(subJob)*10
			taskBID := taskAID + 1

			baseA := filepath.Join(root, fmt.Sprintf("insert_log/%d/2/%d", extCollID, segAID))
			baseB := filepath.Join(root, fmt.Sprintf("insert_log/%d/2/%d", extCollID, segBID))
			manifestA := packed.MarshalManifestPath(baseA, 1)
			manifestB := packed.MarshalManifestPath(baseB, 1)

			var fileA string
			if subJob == indexpb.StatsSubJob_JsonKeyIndexJob {
				dir := filepath.Join(baseA, "_stats/json_stats.500/shared_key_index")
				s.Require().NoError(os.MkdirAll(dir, 0o755))
				fileA = filepath.Join(dir, "uuid.parquet")
			} else {
				dir := filepath.Join(baseA, "_stats/text_index.501")
				s.Require().NoError(os.MkdirAll(dir, 0o755))
				fileA = filepath.Join(dir, "milvus_packed_inverted_index.v3")
			}
			s.Require().NoError(os.WriteFile(fileA, []byte("ext-v3-file"), 0o600))

			s.mt.Segments.SetSegment(segAID, &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID: segAID, CollectionID: extCollID, PartitionID: 2,
					State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
					ManifestPath: manifestA, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				},
			})
			s.mt.Segments.SetSegment(segBID, &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID: segBID, CollectionID: extCollID, PartitionID: 2,
					State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
					ManifestPath: manifestB, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				},
			})

			var allowACommit atomic.Bool
			var removeCalls atomic.Int32
			mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifest).To(func(_ *meta.Meta, _ context.Context, c meta.SegmentManifestCommit) error {
				if c.SegmentID == segAID && !allowACommit.Load() {
					return &packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonPermanent}
				}
				return nil
			}).Build()
			defer mockCommit.UnPatch()

			mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(func(_ *storage.LocalChunkManager, _ context.Context, _ string) error {
				removeCalls.Add(1)
				return nil
			}).Build()
			defer mockRemove.UnPatch()

			var createBCount, dropACount atomic.Int32
			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 100}}).Maybe()
			cluster.EXPECT().CreateStats(int64(1), mock.Anything, mock.Anything).RunAndReturn(func(_ int64, req *workerpb.CreateStatsRequest, _ taskcommon.Resource) error {
				if req.GetTaskID() == taskBID {
					createBCount.Add(1)
				}
				return nil
			}).Maybe()
			cluster.EXPECT().DropStats(mock.Anything, mock.Anything).RunAndReturn(func(_ int64, taskID int64) error {
				if taskID == taskAID {
					dropACount.Add(1)
				}
				return nil
			}).Maybe()
			cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).RunAndReturn(
				func(_ int64, req *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
					results := make([]*workerpb.StatsResult, 0, len(req.GetTaskIDs()))
					for _, id := range req.GetTaskIDs() {
						segID, baseM := segAID, manifestA
						if id == taskBID {
							segID, baseM = segBID, manifestB
						}
						res := &workerpb.StatsResult{
							TaskID: id, State: indexpb.JobState_JobStateFinished,
							CollectionID: extCollID, PartitionID: 2, SegmentID: segID, BaseManifest: baseM,
						}
						if subJob == indexpb.StatsSubJob_JsonKeyIndexJob {
							res.JsonKeyStatsLogs = map[int64]*datapb.JsonKeyStats{
								500: {FieldID: 500, BuildID: id, Version: 1, Files: []string{"shared_key_index/uuid.parquet"}},
							}
						} else {
							res.TextStatsLogs = map[int64]*datapb.TextIndexStats{
								501: {FieldID: 501, BuildID: id, Version: 1, Files: []string{fileA}},
							}
						}
						results = append(results, res)
					}
					return &workerpb.StatsResults{Results: results}, nil
				}).Maybe()

			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, extCollID).Return(&meta.CollectionInfo{ID: extCollID, Schema: extSchema}, nil).Maybe()

			sched := task.NewGlobalTaskScheduler(s.ctx, cluster)
			defer sched.Stop()
			insp := NewStatsInspector(s.ctx, make(chan int64, 1), s.mt, s.stm, sched, s.alloc, handler, nil, s.inspector.ievm)
			sched.Start()

			tAProto := &indexpb.StatsTask{
				CollectionID: extCollID, PartitionID: 2, SegmentID: segAID,
				TaskID: taskAID, Version: 1, NodeID: 1, SubJobType: subJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			}
			tBProto := &indexpb.StatsTask{
				CollectionID: extCollID, PartitionID: 2, SegmentID: segBID,
				TaskID: taskBID, Version: 0, NodeID: 0, SubJobType: subJob,
				State: indexpb.JobState_JobStateInit, CanRecycle: true,
			}
			s.stm.tasks.Insert(taskAID, proto.Clone(tAProto).(*indexpb.StatsTask))
			s.stm.segmentID2Tasks.Insert(createSecondaryIndexKey(segAID, subJob.String()), proto.Clone(tAProto).(*indexpb.StatsTask))
			s.stm.tasks.Insert(taskBID, proto.Clone(tBProto).(*indexpb.StatsTask))
			s.stm.segmentID2Tasks.Insert(createSecondaryIndexKey(segBID, subJob.String()), proto.Clone(tBProto).(*indexpb.StatsTask))

			// Fresh external V3 task (hadAmbiguousPublish == false) hitting permanent NotCommitted error.
			stA := newStatsTask(proto.Clone(tAProto).(*indexpb.StatsTask), 1, s.mt, s.stm, handler, s.alloc, s.inspector.ievm)
			stA.ctx = s.ctx
			stA.onDeferReconcile = insp.deferReconcileTask
			stB := newStatsTask(proto.Clone(tBProto).(*indexpb.StatsTask), 1, s.mt, s.stm, handler, s.alloc, s.inspector.ievm)
			stB.ctx = s.ctx
			stB.onDeferReconcile = insp.deferReconcileTask

			sched.Enqueue(stA)
			sched.Enqueue(stB)

			// External task A immediately defers, releases cap=1, and healthy task B finishes!
			s.Eventually(func() bool {
				return s.stm.GetStatsTaskState(taskBID) == indexpb.JobState_JobStateFinished
			}, 5*time.Second, 10*time.Millisecond)
			s.Equal(int32(1), createBCount.Load())
			s.True(insp.hasDeferredReconcile(taskAID))
			s.Equal(indexpb.JobState_JobStateInProgress, s.stm.GetStatsTaskState(taskAID), "external task stays durable InProgress across restarts")
			s.True(s.stm.HasStatsTask(segAID, subJob), "HasStatsTask prevents duplicate rebuild storms")
			s.Zero(dropACount.Load())
			s.Zero(removeCalls.Load())
			_, err := os.Stat(fileA)
			s.NoError(err)

			// Once permissions recover, deferred reconciliation finishes without recomputing and drops worker job!
			allowACommit.Store(true)
			insp.processDeferredReconciles(s.ctx)
			s.False(insp.hasDeferredReconcile(taskAID))
			s.Equal(indexpb.JobState_JobStateFinished, s.stm.GetStatsTaskState(taskAID))
			s.Equal(int32(1), dropACount.Load())
			s.Zero(removeCalls.Load())
			_, err = os.Stat(fileA)
			s.NoError(err)
		})
	}
}

func (s *statsInspectorSuite) TestDeferredReconcile_StopCancelsImmediatelyWithoutChainingDrop() {
	origReqTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue("2")
	defer Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue(origReqTimeout)
	origCheckInterval := Params.DataCoordCfg.TaskCheckInterval.SwapTempValue("1")
	defer Params.DataCoordCfg.TaskCheckInterval.SwapTempValue(origCheckInterval)

	// Build a REAL session.Cluster + NodeManager + blocking DataNodeClient.
	queryStarted := make(chan struct{})
	var queryStartedOnce sync.Once
	var dropCalls atomic.Int32

	mockClient := internalmocks.NewMockDataNodeClient(s.T())
	mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ *workerpb.QueryTaskRequest, _ ...grpc.CallOption) (*workerpb.QueryTaskResponse, error) {
			queryStartedOnce.Do(func() { close(queryStarted) })
			<-ctx.Done()
			return nil, ctx.Err()
		},
	).Once()
	mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *workerpb.DropTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
			dropCalls.Add(1)
			return merr.Success(), nil
		},
	).Maybe()

	mockNM := session.NewMockNodeManager(s.T())
	mockNM.EXPECT().GetClient(int64(77)).Return(mockClient, nil).Maybe()
	realCluster := session.NewCluster(mockNM)

	collID, partID, segID, taskID := int64(9700), int64(2), int64(971), int64(9701)
	s.mt.Segments.SetSegment(segID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: segID, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Flushed, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
		},
	})
	tProto := &indexpb.StatsTask{
		CollectionID: collID, PartitionID: partID, SegmentID: segID,
		TaskID: taskID, Version: 1, NodeID: 77, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
	}
	s.stm.tasks.Insert(taskID, proto.Clone(tProto).(*indexpb.StatsTask))

	insp := NewStatsInspector(s.ctx, make(chan int64, 1), s.mt, s.stm, s.scheduler, s.alloc, nil, nil, s.inspector.ievm)
	insp.SetCluster(realCluster)

	st := newStatsTask(proto.Clone(tProto).(*indexpb.StatsTask), 1, s.mt, s.stm, nil, nil, nil)
	st.ctx = insp.ctx
	insp.deferReconcileTask(st)

	// Run processDeferredReconciles under insp.loopWg (same lifecycle as reconcileDeferredLoop).
	insp.loopWg.Add(1)
	go func() {
		defer insp.loopWg.Done()
		insp.processDeferredReconciles(insp.ctx)
	}()

	select {
	case <-queryStarted:
	case <-time.After(2 * time.Second):
		s.FailNow("real Cluster.QueryStatsWithContext did not start blocking QueryTask RPC")
	}

	// Stop() MUST cancel the in-flight 2s QueryTask RPC immediately (< 300ms),
	// chain ZERO DropTask RPCs, and leave task state untouched (InProgress).
	stopStart := time.Now()
	insp.Stop()
	stopElapsed := time.Since(stopStart)

	s.Less(stopElapsed, 300*time.Millisecond, "Inspector.Stop must cancel blocking QueryStatsWithContext well before 2s RequestTimeoutSeconds")
	s.Zero(dropCalls.Load(), "canceled QueryStats must NOT chain DropTask RPC")
	s.Equal(indexpb.JobState_JobStateInProgress, s.stm.GetStatsTaskState(taskID), "canceled reconcile must NOT reset task to Init")
	s.True(insp.hasDeferredReconcile(taskID), "canceled reconcile keeps task tracked until next lifecycle")
}

func (s *statsInspectorSuite) TestDeferredReconcile_IsolatedFromGCAndBoundedConcurrency() {
	s.Run("slow deferred worker RPCs do not stall GC cleanupStatsTasksLoop", func() {
		origGC := Params.DataCoordCfg.GCInterval.SwapTempValue("1")
		defer Params.DataCoordCfg.GCInterval.SwapTempValue(origGC)

		collID, partID := int64(9800), int64(2)
		gcTaskID := int64(98999)
		s.stm.tasks.Insert(gcTaskID, &indexpb.StatsTask{
			CollectionID: collID, PartitionID: partID, SegmentID: 9899,
			TaskID: gcTaskID, Version: 1, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
			State: indexpb.JobState_JobStateFinished, CanRecycle: true,
		})

		blockSlow := make(chan struct{})
		slowStarted := make(chan struct{})
		var slowOnce sync.Once
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(int64(88), mock.Anything).RunAndReturn(
			func(_ int64, _ *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
				slowOnce.Do(func() { close(slowStarted) })
				<-blockSlow
				return &workerpb.StatsResults{}, nil
			},
		).Maybe()

		insp := NewStatsInspector(s.ctx, make(chan int64, 1), s.mt, s.stm, s.scheduler, s.alloc, nil, nil, s.inspector.ievm)
		insp.SetCluster(cluster)

		// Queue 8 slow deferred tasks on node 88.
		for i := int64(0); i < 8; i++ {
			segID := int64(9801) + i
			tID := int64(98001) + i
			s.mt.Segments.SetSegment(segID, &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID: segID, CollectionID: collID, PartitionID: partID,
					State: commonpb.SegmentState_Flushed, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				},
			})
			tp := &indexpb.StatsTask{
				CollectionID: collID, PartitionID: partID, SegmentID: segID,
				TaskID: tID, Version: 1, NodeID: 88, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			}
			s.stm.tasks.Insert(tID, proto.Clone(tp).(*indexpb.StatsTask))
			st := newStatsTask(proto.Clone(tp).(*indexpb.StatsTask), 1, s.mt, s.stm, nil, nil, nil)
			st.ctx = insp.ctx
			insp.deferReconcileTask(st)
		}

		// Launch deferred reconcile in background AND GC loop independently.
		insp.loopWg.Add(2)
		go func() {
			defer insp.loopWg.Done()
			insp.processDeferredReconciles(insp.ctx)
		}()
		go insp.cleanupStatsTasksLoop()

		select {
		case <-slowStarted:
		case <-time.After(2 * time.Second):
			s.FailNow("slow deferred RPC did not start")
		}

		// GC MUST recycle gcTaskID while slow deferred RPCs are still blocked!
		s.Eventually(func() bool {
			return s.stm.GetStatsTask(gcTaskID) == nil
		}, 3*time.Second, 20*time.Millisecond, "cleanupStatsTasksLoop GC must not be stalled by slow deferred worker RPCs")

		close(blockSlow)
		insp.Stop()
	})

	s.Run("bounded batch size, round-robin cursor, and concurrent execution prevent head-of-line blocking", func() {
		collID, partID := int64(9900), int64(2)
		const totalTasks = 70 // > deferredReconcileBatchSize (64)

		var inFlight, maxInFlight atomic.Int32
		var visited sync.Map
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, req *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(15 * time.Millisecond)
				inFlight.Add(-1)
				id := req.GetTaskIDs()[0]
				visited.Store(id, true)
				return &workerpb.StatsResults{
					Results: []*workerpb.StatsResult{{TaskID: id, State: indexpb.JobState_JobStateInProgress}},
				}, nil
			},
		).Maybe()

		insp := NewStatsInspector(s.ctx, make(chan int64, 1), s.mt, s.stm, s.scheduler, s.alloc, nil, nil, s.inspector.ievm)
		insp.SetCluster(cluster)

		for i := int64(0); i < totalTasks; i++ {
			segID := int64(99001) + i
			tID := int64(990001) + i
			s.mt.Segments.SetSegment(segID, &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID: segID, CollectionID: collID, PartitionID: partID,
					State: commonpb.SegmentState_Flushed, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				},
			})
			tp := &indexpb.StatsTask{
				CollectionID: collID, PartitionID: partID, SegmentID: segID,
				TaskID: tID, Version: 1, NodeID: 99, SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			}
			s.stm.tasks.Insert(tID, proto.Clone(tp).(*indexpb.StatsTask))
			st := newStatsTask(proto.Clone(tp).(*indexpb.StatsTask), 1, s.mt, s.stm, nil, nil, nil)
			st.ctx = insp.ctx
			insp.deferReconcileTask(st)
		}

		// Tick 1: bounded at deferredReconcileBatchSize (64) and runs concurrently (maxInFlight > 1 and <= 16).
		insp.processDeferredReconciles(s.ctx)
		countVisited := func() int {
			n := 0
			visited.Range(func(_, _ any) bool { n++; return true })
			return n
		}
		s.Equal(deferredReconcileBatchSize, countVisited(), "first tick must cap batch at deferredReconcileBatchSize")
		s.Greater(maxInFlight.Load(), int32(1), "batch must run concurrently rather than serially")
		s.LessOrEqual(maxInFlight.Load(), int32(deferredReconcileConcurrency), "concurrency must be bounded")

		// Tick 2: FIFO queue visits the remaining tasks (all 70 visited across 2 ticks).
		insp.processDeferredReconciles(s.ctx)
		s.Equal(totalTasks, countVisited(), "FIFO queue must reach all remaining tasks on the next tick")
	})
}

func (s *statsInspectorSuite) TestDeferredReconcile_FIFOFairnessUnderContinuousHighIDArrivals() {
	runCase := func(name string, newHighIDsPerRound int) {
		s.Run(name, func() {
			collID, partID := int64(9910), int64(2)
			const oldTaskID = int64(900)
			const oldSegID = int64(900)

			var oldDrops atomic.Int32
			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().QueryStats(int64(91), mock.Anything).RunAndReturn(
				func(_ int64, req *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
					id := req.GetTaskIDs()[0]
					if id == oldTaskID {
						return &workerpb.StatsResults{
							Results: []*workerpb.StatsResult{{
								TaskID:       oldTaskID,
								State:        indexpb.JobState_JobStateFinished,
								CollectionID: collID,
								PartitionID:  partID,
								SegmentID:    oldSegID,
								TextStatsLogs: map[int64]*datapb.TextIndexStats{
									101: {FieldID: 101, BuildID: oldTaskID, Version: 1, Files: []string{"text/a"}},
								},
							}},
						}, nil
					}
					// Newer higher-ID tasks remain in progress so they stay in the deferred queue.
					return &workerpb.StatsResults{
						Results: []*workerpb.StatsResult{{
							TaskID: id,
							State:  indexpb.JobState_JobStateInProgress,
						}},
					}, nil
				},
			).Maybe()
			cluster.EXPECT().DropStats(int64(91), mock.Anything).RunAndReturn(
				func(_ int64, taskID int64) error {
					if taskID == oldTaskID {
						oldDrops.Add(1)
					}
					return nil
				},
			).Maybe()

			// Fresh MetaStore & Meta so segment updates for oldSegID persist cleanly.
			catalog := mocks.NewGenericCatalog(s.T())
			catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*indexpb.StatsTask{}), nil).Maybe()

			mt := &meta.Meta{
				Catalog:   catalog,
				MetaStore: s.mt.MetaStore,
				Segments:  meta.NewSegmentsInfoWithSegments(nil),
			}
			stm, err := NewStatsTaskMeta(s.ctx, catalog)
			s.Require().NoError(err)

			insp := NewStatsInspector(s.ctx, make(chan int64, 1), mt, stm, s.scheduler, s.alloc, nil, nil, s.inspector.ievm)
			insp.SetCluster(cluster)

			enqueueDeferred := func(taskID, segID int64) {
				mt.Segments.SetSegment(segID, &meta.SegmentInfo{
					SegmentInfo: &datapb.SegmentInfo{
						ID: segID, CollectionID: collID, PartitionID: partID,
						State: commonpb.SegmentState_Flushed, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
					},
				})
				tp := &indexpb.StatsTask{
					CollectionID: collID, PartitionID: partID, SegmentID: segID,
					TaskID: taskID, Version: 1, NodeID: 91, SubJobType: indexpb.StatsSubJob_TextIndexJob,
					State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
				}
				stm.tasks.Insert(taskID, proto.Clone(tp).(*indexpb.StatsTask))
				st := newStatsTask(proto.Clone(tp).(*indexpb.StatsTask), 1, mt, stm, nil, nil, nil)
				st.ctx = insp.ctx
				insp.deferReconcileTask(st)
			}

			// Seed an initial full batch (64) of higher-ID tasks BEFORE oldTaskID (900)
			// so 900 sits behind batch 1, then keep adding newHighIDsPerRound higher-ID
			// tasks every round. Under the old taskID cursor, +64 higher IDs per round
			// would starve 900 forever; under strict FIFO, 900 completes on round 2.
			nextHighID := int64(1001)
			for i := 0; i < deferredReconcileBatchSize; i++ {
				enqueueDeferred(nextHighID, nextHighID)
				nextHighID++
			}
			enqueueDeferred(oldTaskID, oldSegID)

			finishedInRound := -1
			for round := 1; round <= 4; round++ {
				if round > 1 {
					for i := 0; i < newHighIDsPerRound; i++ {
						enqueueDeferred(nextHighID, nextHighID)
						nextHighID++
					}
				}
				insp.processDeferredReconciles(s.ctx)
				if stm.GetStatsTaskState(oldTaskID) == indexpb.JobState_JobStateFinished {
					finishedInRound = round
					break
				}
			}

			s.Equal(2, finishedInRound, "older task 900 must complete in round 2 under strict FIFO despite continuous higher-ID arrivals")
			s.Equal(int32(1), oldDrops.Load(), "old task 900 must be dropped on worker exactly once")
			s.False(insp.hasDeferredReconcile(oldTaskID), "finished task 900 must leave deferred queue")
		})
	}

	runCase("64 new higher IDs every round never starve older task 900", deferredReconcileBatchSize)
	runCase("control 63 new higher IDs every round", deferredReconcileBatchSize-1)
}

func (s *statsInspectorSuite) TestDeferredReconcile_TerminalDropDrainsBeforeStopReturns() {
	origTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue("5")
	defer Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue(origTimeout)

	const (
		collID = int64(9920)
		partID = int64(2)
		segID  = int64(9921)
		taskID = int64(99201)
		nodeID = int64(77)
	)

	var kvMu sync.Mutex
	durableTasks := map[int64]*indexpb.StatsTask{
		taskID: {
			CollectionID: collID, PartitionID: partID, SegmentID: segID,
			TaskID: taskID, Version: 1, NodeID: nodeID, SubJobType: indexpb.StatsSubJob_TextIndexJob,
			State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
		},
	}
	newCatalog := func() *mocks.GenericCatalog {
		cat := mocks.NewGenericCatalog(s.T())
		cat.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
				kvMu.Lock()
				defer kvMu.Unlock()
				list := make([]*indexpb.StatsTask, 0, len(durableTasks))
				for _, t := range durableTasks {
					list = append(list, proto.Clone(t).(*indexpb.StatsTask))
				}
				return mocks.ListResultOf(list), nil
			},
		).Maybe()
		cat.EXPECT().Update(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, actions ...metastore.UpdateAction) error {
				kvMu.Lock()
				defer kvMu.Unlock()
				for _, act := range actions {
					t, ok := act.Entry.(*indexpb.StatsTask)
					if !ok {
						continue
					}
					if act.Type == metastore.ActionDelete {
						delete(durableTasks, t.GetTaskID())
					} else {
						durableTasks[t.GetTaskID()] = proto.Clone(t).(*indexpb.StatsTask)
					}
				}
				return nil
			},
		).Maybe()
		return cat
	}

	mt := &meta.Meta{
		Catalog:   newCatalog(),
		MetaStore: s.mt.MetaStore,
		Segments:  meta.NewSegmentsInfoWithSegments(nil),
	}
	mt.Segments.SetSegment(segID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: segID, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Flushed, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
		},
	})

	finishedPayload, err := proto.Marshal(&workerpb.QueryJobsV2Response{
		Result: &workerpb.QueryJobsV2Response_StatsJobResults{
			StatsJobResults: &workerpb.StatsResults{
				Results: []*workerpb.StatsResult{{
					TaskID:       taskID,
					State:        indexpb.JobState_JobStateFinished,
					CollectionID: collID,
					PartitionID:  partID,
					SegmentID:    segID,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{
						101: {FieldID: 101, BuildID: taskID, Version: 1, Files: []string{"text/idx1"}},
					},
				}},
			},
		},
	})
	s.Require().NoError(err)

	var workerHasJob atomic.Bool
	workerHasJob.Store(true)
	var inTakeover atomic.Bool
	var queryAfterTakeover, createCalls, dropDelivered atomic.Int32
	dropEntered := make(chan struct{})
	var dropEnteredOnce sync.Once
	var stateAtDropEntry atomic.Int32

	mockClient := internalmocks.NewMockDataNodeClient(s.T())
	mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *workerpb.CreateTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
			createCalls.Add(1)
			return merr.Success(), nil
		},
	).Maybe()
	mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ *workerpb.QueryTaskRequest, _ ...grpc.CallOption) (*workerpb.QueryTaskResponse, error) {
			if inTakeover.Load() {
				queryAfterTakeover.Add(1)
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			props := taskcommon.NewProperties(nil)
			props.AppendTaskState(taskcommon.Finished)
			return &workerpb.QueryTaskResponse{
				Status:     merr.Success(),
				Properties: props,
				Payload:    finishedPayload,
			}, nil
		},
	).Maybe()
	mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ *workerpb.DropTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
			kvMu.Lock()
			if t := durableTasks[taskID]; t != nil {
				stateAtDropEntry.Store(int32(t.GetState()))
			}
			kvMu.Unlock()
			dropEnteredOnce.Do(func() { close(dropEntered) })
			// Simulate 250ms network latency while Inspector.Stop() is already running.
			// Terminal DropTaskOnWorker uses its independent bounded RequestTimeoutSeconds (5s)
			// budget so Stop() does NOT cancel it and waits via loopWg.Wait().
			select {
			case <-time.After(250 * time.Millisecond):
				workerHasJob.Store(false)
				dropDelivered.Add(1)
				return merr.Success(), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	).Maybe()

	mockNM := session.NewMockNodeManager(s.T())
	mockNM.EXPECT().GetClient(nodeID).Return(mockClient, nil).Maybe()
	realCluster := session.NewCluster(mockNM)

	stm1, err := NewStatsTaskMeta(s.ctx, newCatalog())
	s.Require().NoError(err)
	insp1 := NewStatsInspector(s.ctx, make(chan int64, 1), mt, stm1, s.scheduler, s.alloc, nil, nil, s.inspector.ievm)
	insp1.SetCluster(realCluster)

	st1 := newStatsTask(proto.Clone(stm1.GetStatsTask(taskID)).(*indexpb.StatsTask), 1, mt, stm1, nil, nil, nil)
	st1.ctx = insp1.ctx
	insp1.deferReconcileTask(st1)

	insp1.loopWg.Add(1)
	go func() {
		defer insp1.loopWg.Done()
		insp1.processDeferredReconciles(insp1.ctx)
	}()

	select {
	case <-dropEntered:
	case <-time.After(2 * time.Second):
		s.FailNow("reconcileDeferredTask did not reach terminal DropTask")
	}

	// Call Inspector.Stop() while terminal DropTask is in flight (250ms latency, 5s budget).
	stopStart := time.Now()
	insp1.Stop()
	stopElapsed := time.Since(stopStart)

	s.Equal(int32(indexpb.JobState_JobStateFinished), stateAtDropEntry.Load(), "JobStateFinished must persist before terminal DropTask runs")
	s.GreaterOrEqual(stopElapsed, 150*time.Millisecond, "Inspector.Stop must drain in-flight terminal DropTask via loopWg.Wait()")
	s.Equal(int32(1), dropDelivered.Load(), "terminal DropTask must complete under its independent RequestTimeoutSeconds budget despite Stop()")
	s.False(workerHasJob.Load(), "worker job must be dropped before Stop() returns")
	s.False(insp1.hasDeferredReconcile(taskID), "completed task must leave deferred queue")

	// Simulate column replace clearing segment stats followed by baseline DataCoord takeover:
	// Finished task is skipped on ReloadFromMeta (0 QueryStats, 0 CreateStats, 0 stale SetJobInfo)
	// and recycled cleanly by GC so fresh rebuild can proceed.
	mt.Segments.SetSegment(segID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: segID, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Flushed, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
		},
	})
	inTakeover.Store(true)
	stm2, err := NewStatsTaskMeta(s.ctx, newCatalog())
	s.Require().NoError(err)
	sched2 := task.NewGlobalTaskScheduler(s.ctx, realCluster)
	insp2 := NewStatsInspector(s.ctx, make(chan int64, 1), mt, stm2, sched2, s.alloc, nil, nil, s.inspector.ievm)
	insp2.SetCluster(realCluster)
	insp2.ReloadFromMeta()
	sched2.Start()
	sched2.Stop()
	insp2.Stop()

	s.Zero(queryAfterTakeover.Load(), "takeover must skip already-Finished task (0 QueryStats)")
	s.Zero(createCalls.Load(), "takeover must never recompute (0 CreateStats)")
	s.Empty(mt.GetHealthySegment(s.ctx, segID).GetTextStatsLogs(), "takeover must never replay stale stats onto replaced column")
	s.Contains(stm2.CanCleanedTasks(), taskID, "GC must recycle Finished task cleanly")
	s.NoError(stm2.DropStatsTask(s.ctx, taskID))
	s.False(stm2.HasStatsTask(segID, indexpb.StatsSubJob_TextIndexJob))
}

func (s *statsInspectorSuite) TestDeferredReconcile_DiscardRejectedOrderAndIndependentBudgets() {
	s.Run("drop_failure_deletes_zero_files_and_keeps_task_in_progress", func() {
		mt, err := meta.NewMemoryMeta(s.T())
		s.Require().NoError(err)

		root := s.T().TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		mt.ChunkManager = cm

		const (
			collID = int64(9996)
			partID = int64(2)
			segID  = int64(99961)
			taskID = int64(99962)
			nodeID = int64(92)
		)
		mt.AddCollection(&meta.CollectionInfo{
			ID: collID,
			Schema: &schemapb.CollectionSchema{
				ExternalSource: "s3://ext-drop-fail",
				ExternalSpec:   `{"format":"parquet"}`,
				Fields:         []*schemapb.FieldSchema{{FieldID: 101, Name: "t", DataType: schemapb.DataType_VarChar, ExternalField: "col_t"}},
			},
		})
		segBase := filepath.Join(root, fmt.Sprintf("insert_log/%d/%d/%d", collID, partID, segID))
		m1 := packed.MarshalManifestPath(segBase, 1)
		fDir := filepath.Join(segBase, "_stats/text_index.101")
		s.Require().NoError(os.MkdirAll(fDir, 0o755))
		fPath := filepath.Join(fDir, "keep_on_drop_fail.idx")
		s.Require().NoError(os.WriteFile(fPath, []byte("keep"), 0o600))

		var multiRemoveCalls atomic.Int32
		mockMR := mockey.Mock((*storage.LocalChunkManager).MultiRemove).To(func(_ *storage.LocalChunkManager, _ context.Context, _ []string) error {
			multiRemoveCalls.Add(1)
			return nil
		}).Build()
		defer mockMR.UnPatch()

		cat := mocks.NewGenericCatalog(s.T())
		cat.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(
			mocks.ListResultOf([]*indexpb.StatsTask{{
				CollectionID: collID, PartitionID: partID, SegmentID: segID,
				TaskID: taskID, Version: 1, NodeID: nodeID, SubJobType: indexpb.StatsSubJob_TextIndexJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			}}), nil,
		).Maybe()
		stm, err := NewStatsTaskMeta(s.ctx, cat)
		s.Require().NoError(err)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(nodeID, taskID).Return(merr.WrapErrServiceUnavailable("dn timeout")).Once()

		st := newStatsTask(proto.Clone(stm.GetStatsTask(taskID)).(*indexpb.StatsTask), 1, mt, stm, nil, nil, nil)
		st.ctx = s.ctx
		st.discardRejectedStatsResult(s.ctx, cluster, &workerpb.StatsResult{
			TaskID: taskID, State: indexpb.JobState_JobStateFinished,
			CollectionID: collID, PartitionID: partID, SegmentID: segID, BaseManifest: m1,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {FieldID: 101, BuildID: taskID, Version: 1, Files: []string{fPath}},
			},
		}, "stale")

		s.Zero(multiRemoveCalls.Load(), "MultiRemove must NEVER run if DropStats fails")
		_, statErr := os.Stat(fPath)
		s.NoError(statErr, "file must remain untouched on disk when DropStats fails")
		s.True(stm.HasStatsTask(segID, indexpb.StatsSubJob_TextIndexJob), "task meta must remain when DropStats fails")
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
	})

	s.Run("strict_order_DropStats_then_MultiRemove_then_DropStatsTask_with_independent_fresh_budgets", func() {
		origReqTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue("60")
		defer Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue(origReqTimeout)

		mt, err := meta.NewMemoryMeta(s.T())
		s.Require().NoError(err)

		root := s.T().TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		mt.ChunkManager = cm

		const (
			collID = int64(9997)
			partID = int64(2)
			segID  = int64(99971)
			taskID = int64(99972)
			nodeID = int64(93)
		)
		mt.AddCollection(&meta.CollectionInfo{
			ID: collID,
			Schema: &schemapb.CollectionSchema{
				ExternalSource: "s3://ext-order",
				ExternalSpec:   `{"format":"parquet"}`,
				Fields:         []*schemapb.FieldSchema{{FieldID: 101, Name: "t", DataType: schemapb.DataType_VarChar, ExternalField: "col_t"}},
			},
		})
		segBase := filepath.Join(root, fmt.Sprintf("insert_log/%d/%d/%d", collID, partID, segID))
		m1 := packed.MarshalManifestPath(segBase, 1)
		fDir := filepath.Join(segBase, "_stats/text_index.101")
		s.Require().NoError(os.MkdirAll(fDir, 0o755))
		staleFile := filepath.Join(fDir, "stale.idx")
		s.Require().NoError(os.WriteFile(staleFile, []byte("stale"), 0o600))

		var mu sync.Mutex
		var order []string
		var dropCtxDeadline, cleanupCtxDeadline time.Time
		var dropHasDL, cleanupHasDL, kvHasDL bool

		mockClient := internalmocks.NewMockDataNodeClient(s.T())
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ *workerpb.DropTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
				mu.Lock()
				order = append(order, "DropStats")
				dropCtxDeadline, dropHasDL = ctx.Deadline()
				mu.Unlock()
				// Simulate slow worker drop before Step 2.
				time.Sleep(150 * time.Millisecond)
				return merr.Success(), nil
			},
		).Once()
		mockNM := session.NewMockNodeManager(s.T())
		mockNM.EXPECT().GetClient(nodeID).Return(mockClient, nil).Maybe()
		realCluster := session.NewCluster(mockNM)

		mockMR := mockey.Mock((*storage.LocalChunkManager).MultiRemove).To(
			func(_ *storage.LocalChunkManager, ctx context.Context, _ []string) error {
				mu.Lock()
				order = append(order, "MultiRemove")
				cleanupCtxDeadline, cleanupHasDL = ctx.Deadline()
				mu.Unlock()
				// Simulate slow storage removal before Step 3.
				time.Sleep(150 * time.Millisecond)
				return nil
			},
		).Build()
		defer mockMR.UnPatch()

		cat := mocks.NewGenericCatalog(s.T())
		cat.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(
			mocks.ListResultOf([]*indexpb.StatsTask{{
				CollectionID: collID, PartitionID: partID, SegmentID: segID,
				TaskID: taskID, Version: 1, NodeID: nodeID, SubJobType: indexpb.StatsSubJob_TextIndexJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			}}), nil,
		).Maybe()
		cat.EXPECT().Update(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ ...metastore.UpdateAction) error {
				mu.Lock()
				order = append(order, "DropStatsTask")
				_, kvHasDL = ctx.Deadline()
				mu.Unlock()
				s.NoError(ctx.Err())
				return nil
			},
		).Once()
		stm, err := NewStatsTaskMeta(s.ctx, cat)
		s.Require().NoError(err)

		st := newStatsTask(proto.Clone(stm.GetStatsTask(taskID)).(*indexpb.StatsTask), 1, mt, stm, nil, nil, nil)
		st.ctx = s.ctx
		st.discardRejectedStatsResult(s.ctx, realCluster, &workerpb.StatsResult{
			TaskID: taskID, State: indexpb.JobState_JobStateFinished,
			CollectionID: collID, PartitionID: partID, SegmentID: segID, BaseManifest: m1,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {FieldID: 101, BuildID: taskID, Version: 1, Files: []string{staleFile}},
			},
		}, "stale")

		s.Equal([]string{"DropStats", "MultiRemove", "DropStatsTask"}, order, "DropStats MUST run before MultiRemove and DropStatsTask")
		s.True(dropHasDL)
		s.GreaterOrEqual(time.Until(dropCtxDeadline), 30*time.Second, "DropStats uses RequestTimeoutSeconds (60s)")
		s.True(cleanupHasDL)
		s.GreaterOrEqual(time.Until(cleanupCtxDeadline), 30*time.Second, "MultiRemove uses its own fresh RequestTimeoutSeconds (60s) budget")
		s.False(kvHasDL, "DropStatsTask uses lifecycle ctx without inheriting a short Step 1/2 deadline")
		s.Equal(indexpb.JobState_JobStateNone, st.GetState())
		s.False(stm.HasStatsTask(segID, indexpb.StatsSubJob_TextIndexJob))
	})
}

func (s *statsInspectorSuite) TestDeferredReconcile_BackgroundTerminalWriteDrainsOnStopV2AndV3() {
	origTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue("5")
	defer Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue(origTimeout)
	origSchedInterval := paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
	defer paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue(origSchedInterval)
	origMaxInProg := paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue("1")
	defer paramtable.Get().DataCoordCfg.MaxInProgressStatsTasks.SwapTempValue(origMaxInProg)

	runDelayedReplySubcase := func(name string, isV3 bool) {
		s.Run(name, func() {
			const (
				collID = int64(9980)
				partID = int64(2)
				segID  = int64(99801)
				taskID = int64(99811)
				nodeID = int64(84)
			)

			root := s.T().TempDir()
			segBase := filepath.Join(root, fmt.Sprintf("insert_log/%d/%d/%d", collID, partID, segID))
			m1 := packed.MarshalManifestPath(segBase, 1)
			m2 := packed.MarshalManifestPath(segBase, 2)

			var kvMu sync.Mutex
			durableTasks := map[int64]*indexpb.StatsTask{
				taskID: {
					CollectionID: collID, PartitionID: partID, SegmentID: segID,
					TaskID: taskID, Version: 1, NodeID: nodeID, SubJobType: indexpb.StatsSubJob_TextIndexJob,
					State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
				},
			}

			finishWriteEntered := make(chan struct{})
			var finishWriteOnce sync.Once
			var v2UpdateAttempt atomic.Int32
			var v3CommitAttempt atomic.Int32

			newStatsCatalog := func(delayFinishReply bool) *mocks.GenericCatalog {
				cat := mocks.NewGenericCatalog(s.T())
				cat.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).RunAndReturn(
					func(_ context.Context, _ *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
						kvMu.Lock()
						defer kvMu.Unlock()
						list := make([]*indexpb.StatsTask, 0, len(durableTasks))
						for _, t := range durableTasks {
							list = append(list, proto.Clone(t).(*indexpb.StatsTask))
						}
						return mocks.ListResultOf(list), nil
					},
				).Maybe()
				cat.EXPECT().Update(mock.Anything, mock.Anything).RunAndReturn(
					func(ctx context.Context, actions ...metastore.UpdateAction) error {
						isFinishWrite := false
						kvMu.Lock()
						for _, act := range actions {
							t, ok := act.Entry.(*indexpb.StatsTask)
							if !ok {
								continue
							}
							if act.Type == metastore.ActionDelete {
								delete(durableTasks, t.GetTaskID())
							} else {
								durableTasks[t.GetTaskID()] = proto.Clone(t).(*indexpb.StatsTask)
								if t.GetState() == indexpb.JobState_JobStateFinished {
									isFinishWrite = true
								}
							}
						}
						kvMu.Unlock()
						if delayFinishReply && isFinishWrite {
							finishWriteOnce.Do(func() { close(finishWriteEntered) })
							select {
							case <-time.After(350 * time.Millisecond):
								return nil
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						return nil
					},
				).Maybe()
				return cat
			}

			mt, err := meta.NewMemoryMeta(s.T())
			s.Require().NoError(err)
			if isV3 {
				s.Require().NoError(mt.AddSegment(s.ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: segID, CollectionID: collID, PartitionID: partID,
					State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3,
					ManifestPath: m1, NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				})))
				commitMock := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
					func(_ context.Context, _ *packed.ManifestIOContext, _ string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
						if v3CommitAttempt.Add(1) == 1 {
							return packed.ManifestUpdateResult{}, &packed.ManifestCommitError{
								Outcome: packed.ManifestNotCommitted,
								Err:     objectstorage.ErrLoonPermanent,
							}
						}
						return meta.MockManifestUpdateResult(m2, updates), nil
					},
				).Build()
				defer commitMock.UnPatch()
			} else {
				s.Require().NoError(mt.AddSegment(s.ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: segID, CollectionID: collID, PartitionID: partID,
					State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2,
					NumOfRows: 100, Level: datapb.SegmentLevel_L2,
				})))
				origSegCat := mt.Catalog
				segCat := mocks.NewGenericCatalog(s.T())
				segCat.EXPECT().Update(mock.Anything, mock.Anything).RunAndReturn(
					func(ctx context.Context, actions ...metastore.UpdateAction) error {
						if v2UpdateAttempt.Add(1) == 1 {
							return merr.WrapErrIoFailedReason(fmt.Sprintf("etcd put failed: %v", rpctypes.ErrRequestTooLarge))
						}
						return origSegCat.Update(ctx, actions...)
					},
				).Maybe()
				mt.Catalog = segCat
			}

			finishedPayload, err := proto.Marshal(&workerpb.QueryJobsV2Response{
				Result: &workerpb.QueryJobsV2Response_StatsJobResults{
					StatsJobResults: &workerpb.StatsResults{
						Results: []*workerpb.StatsResult{{
							TaskID: taskID, State: indexpb.JobState_JobStateFinished,
							CollectionID: collID, PartitionID: partID, SegmentID: segID,
							TextStatsLogs: map[int64]*datapb.TextIndexStats{
								101: {FieldID: 101, BuildID: taskID, Version: 1, Files: []string{"text/idx1"}},
							},
						}},
					},
				},
			})
			s.Require().NoError(err)

			var inTakeover atomic.Bool
			var queryAfterTakeover, createCalls, dropDelivered atomic.Int32
			mockClient := internalmocks.NewMockDataNodeClient(s.T())
			mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, _ *workerpb.CreateTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
					createCalls.Add(1)
					return merr.Success(), nil
				},
			).Maybe()
			mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).RunAndReturn(
				func(ctx context.Context, _ *workerpb.QueryTaskRequest, _ ...grpc.CallOption) (*workerpb.QueryTaskResponse, error) {
					if inTakeover.Load() {
						queryAfterTakeover.Add(1)
					}
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					props := taskcommon.NewProperties(nil)
					props.AppendTaskState(taskcommon.Finished)
					return &workerpb.QueryTaskResponse{
						Status: merr.Success(), Properties: props, Payload: finishedPayload,
					}, nil
				},
			).Maybe()
			mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).RunAndReturn(
				func(ctx context.Context, _ *workerpb.DropTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					dropDelivered.Add(1)
					return merr.Success(), nil
				},
			).Maybe()

			mockNM := session.NewMockNodeManager(s.T())
			mockNM.EXPECT().GetClient(nodeID).Return(mockClient, nil).Maybe()
			realCluster := session.NewCluster(mockNM)

			stm1, err := NewStatsTaskMeta(s.ctx, newStatsCatalog(true))
			s.Require().NoError(err)
			sched1 := task.NewGlobalTaskScheduler(s.ctx, realCluster)
			insp1 := NewStatsInspector(s.ctx, make(chan int64, 1), mt, stm1, sched1, s.alloc, nil, nil, s.inspector.ievm)
			insp1.SetCluster(realCluster)
			insp1.ReloadFromMeta()
			sched1.Start()

			// Wait until round 1 hands off to deferred reconciler, releasing cap=1 slot.
			s.Require().Eventually(func() bool {
				return insp1.hasDeferredReconcile(taskID)
			}, 3*time.Second, 10*time.Millisecond, "round 1 permanent uncommitted failure must defer to background reconciler")

			// Run background reconcileDeferredTask; round 2 publishes and enters the 350ms Finished KV write.
			insp1.loopWg.Add(1)
			go func() {
				defer insp1.loopWg.Done()
				insp1.processDeferredReconciles(insp1.ctx)
			}()

			select {
			case <-finishWriteEntered:
			case <-time.After(3 * time.Second):
				s.FailNow("background reconcileDeferredTask did not reach Finished KV write")
			}

			// At 70ms, stop in server.go order: scheduler first, then inspector.
			time.Sleep(70 * time.Millisecond)
			stopStart := time.Now()
			sched1.Stop()
			insp1.Stop()
			stopElapsed := time.Since(stopStart)

			s.GreaterOrEqual(stopElapsed, 200*time.Millisecond, "Inspector.Stop must wait for bounded KV drain + DropTaskOnWorker")
			s.Equal(int32(1), dropDelivered.Load(), "DropStats must be delivered once after drained Finished KV write")
			s.False(insp1.hasDeferredReconcile(taskID))
			kvMu.Lock()
			s.Equal(indexpb.JobState_JobStateFinished, durableTasks[taskID].GetState())
			kvMu.Unlock()
			if isV3 {
				s.Equal(m2, mt.GetHealthySegment(s.ctx, segID).GetManifestPath())
			}

			// Restart & GC verification: Finished task is skipped and recycled cleanly.
			inTakeover.Store(true)
			stm2, err := NewStatsTaskMeta(s.ctx, newStatsCatalog(false))
			s.Require().NoError(err)
			sched2 := task.NewGlobalTaskScheduler(s.ctx, realCluster)
			insp2 := NewStatsInspector(s.ctx, make(chan int64, 1), mt, stm2, sched2, s.alloc, nil, nil, s.inspector.ievm)
			insp2.SetCluster(realCluster)
			insp2.ReloadFromMeta()
			sched2.Start()
			sched2.Stop()
			insp2.Stop()

			s.Zero(queryAfterTakeover.Load(), "takeover must skip Finished task")
			s.Zero(createCalls.Load(), "takeover must not re-create Finished task")
			s.Contains(stm2.CanCleanedTasks(), taskID, "GC must recycle Finished task cleanly")
			s.NoError(stm2.DropStatsTask(s.ctx, taskID))
			s.False(stm2.HasStatsTask(segID, indexpb.StatsSubJob_TextIndexJob))
		})
	}

	runDelayedReplySubcase("v2_delayed_reply_drains_on_stop", false)
	runDelayedReplySubcase("v3_delayed_reply_drains_on_stop", true)

	s.Run("ambiguous_timeout_after_durable_finish_reads_back_and_drops", func() {
		const (
			collID = int64(9981)
			partID = int64(2)
			segID  = int64(99811)
			taskID = int64(99821)
			nodeID = int64(85)
		)

		var kvMu sync.Mutex
		durableTasks := map[int64]*indexpb.StatsTask{
			taskID: {
				CollectionID: collID, PartitionID: partID, SegmentID: segID,
				TaskID: taskID, Version: 1, NodeID: nodeID, SubJobType: indexpb.StatsSubJob_TextIndexJob,
				State: indexpb.JobState_JobStateInProgress, CanRecycle: true,
			},
		}

		writeEntered := make(chan struct{})
		var writeOnce sync.Once
		var getCalls atomic.Int32
		var dropDelivered atomic.Int32

		cat := mocks.NewGenericCatalog(s.T())
		cat.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
				kvMu.Lock()
				defer kvMu.Unlock()
				list := make([]*indexpb.StatsTask, 0, len(durableTasks))
				for _, t := range durableTasks {
					list = append(list, proto.Clone(t).(*indexpb.StatsTask))
				}
				return mocks.ListResultOf(list), nil
			},
		).Maybe()
		cat.EXPECT().Update(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, actions ...metastore.UpdateAction) error {
				s.NoError(ctx.Err())
				kvMu.Lock()
				for _, act := range actions {
					if t, ok := act.Entry.(*indexpb.StatsTask); ok {
						durableTasks[t.GetTaskID()] = proto.Clone(t).(*indexpb.StatsTask)
					}
				}
				kvMu.Unlock()
				writeOnce.Do(func() { close(writeEntered) })
				// Wait for Inspector.Stop() to cancel insp1.ctx, then return ambiguous timeout after durable commit.
				time.Sleep(150 * time.Millisecond)
				return context.DeadlineExceeded
			},
		).Once()
		cat.EXPECT().Get(mock.Anything, metastore.StatsTaskType, []string{fmt.Sprintf("%d", taskID)}).RunAndReturn(
			func(ctx context.Context, _ *metastore.ModelType, _ []string) (any, metastore.Revision, error) {
				getCalls.Add(1)
				s.NoError(ctx.Err(), "ambiguous read-back must use independent bounded drain ctx even after Inspector.Stop()")
				kvMu.Lock()
				defer kvMu.Unlock()
				return proto.Clone(durableTasks[taskID]).(*indexpb.StatsTask), 2, nil
			},
		).Once()

		mt, err := meta.NewMemoryMeta(s.T())
		s.Require().NoError(err)
		s.Require().NoError(mt.AddSegment(s.ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: segID, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2,
			NumOfRows: 100, Level: datapb.SegmentLevel_L2,
		})))

		finishedPayload, err := proto.Marshal(&workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_StatsJobResults{
				StatsJobResults: &workerpb.StatsResults{
					Results: []*workerpb.StatsResult{{
						TaskID: taskID, State: indexpb.JobState_JobStateFinished,
						CollectionID: collID, PartitionID: partID, SegmentID: segID,
						TextStatsLogs: map[int64]*datapb.TextIndexStats{
							101: {FieldID: 101, BuildID: taskID, Version: 1, Files: []string{"text/idx1"}},
						},
					}},
				},
			},
		})
		s.Require().NoError(err)

		mockClient := internalmocks.NewMockDataNodeClient(s.T())
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ *workerpb.QueryTaskRequest, _ ...grpc.CallOption) (*workerpb.QueryTaskResponse, error) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				props := taskcommon.NewProperties(nil)
				props.AppendTaskState(taskcommon.Finished)
				return &workerpb.QueryTaskResponse{
					Status: merr.Success(), Properties: props, Payload: finishedPayload,
				}, nil
			},
		).Once()
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ *workerpb.DropTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				dropDelivered.Add(1)
				return merr.Success(), nil
			},
		).Once()

		mockNM := session.NewMockNodeManager(s.T())
		mockNM.EXPECT().GetClient(nodeID).Return(mockClient, nil).Maybe()
		realCluster := session.NewCluster(mockNM)

		stm, err := NewStatsTaskMeta(s.ctx, cat)
		s.Require().NoError(err)
		insp := NewStatsInspector(s.ctx, make(chan int64, 1), mt, stm, s.scheduler, s.alloc, nil, nil, s.inspector.ievm)
		insp.SetCluster(realCluster)

		st := newStatsTask(proto.Clone(stm.GetStatsTask(taskID)).(*indexpb.StatsTask), 1, mt, stm, nil, nil, nil)
		st.ctx = insp.ctx
		insp.deferReconcileTask(st)

		insp.loopWg.Add(1)
		go func() {
			defer insp.loopWg.Done()
			insp.processDeferredReconciles(insp.ctx)
		}()

		select {
		case <-writeEntered:
		case <-time.After(2 * time.Second):
			s.FailNow("reconcileDeferredTask did not reach Finished KV write")
		}

		// Cancel Inspector.Stop() while Finished KV write is in flight and about to return DeadlineExceeded.
		insp.Stop()

		s.Equal(int32(1), getCalls.Load(), "ambiguous Finished KV write must read back durable state before exiting")
		s.Equal(int32(1), dropDelivered.Load(), "read-back of durable Finished must trigger DropTaskOnWorker before Stop() returns")
		s.Equal(indexpb.JobState_JobStateFinished, stm.GetStatsTaskState(taskID))
		s.False(insp.hasDeferredReconcile(taskID))
	})
}
