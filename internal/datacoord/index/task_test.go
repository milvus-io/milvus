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

package index

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type indexTaskSuite struct {
	suite.Suite
	mt *meta.Meta
	im *IndexMeta

	collID   int64
	partID   int64
	indexID  int64
	segID    int64
	taskID   int64
	targetID int64
	fieldID  int64
}

func Test_indexTaskSuite(t *testing.T) {
	suite.Run(t, new(indexTaskSuite))
}

func (s *indexTaskSuite) SetupSuite() {
	s.collID = 1
	s.partID = 2
	s.indexID = 3
	s.fieldID = 4
	s.taskID = 1178
	s.segID = 1179
	s.targetID = 1180

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil).Maybe()
	s.mt = &meta.Meta{
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{
				s.segID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:            s.segID,
						CollectionID:  s.collID,
						PartitionID:   s.partID,
						InsertChannel: "ch1",
						NumOfRows:     65535,
						State:         commonpb.SegmentState_Flushed,
						MaxRowNum:     65535,
						Level:         datapb.SegmentLevel_L2,
					},
				},
			},
		},
		IndexCatalog: createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID),
	}
	s.im = s.mt.IndexCatalog.(*IndexMeta)
}

func (s *indexTaskSuite) TestBasicTaskOperations() {
	t := &model.SegmentIndex{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		SegmentID:    s.segID,
		IndexID:      s.indexID,
		BuildID:      s.taskID,
		IndexState:   commonpb.IndexState_Unissued,
		NumRows:      65535,
	}
	it := newIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)

	s.Run("task type and state", func() {
		s.Equal(taskcommon.Index, it.GetTaskType())
		s.Equal(taskcommon.State(it.IndexState), it.GetTaskState())
		s.Equal(int64(1), it.GetTaskSlot())
	})

	s.Run("time management", func() {
		now := time.Now()

		it.SetTaskTime(taskcommon.TimeQueue, now)
		s.Equal(now, it.GetTaskTime(taskcommon.TimeQueue))

		it.SetTaskTime(taskcommon.TimeStart, now)
		s.Equal(now, it.GetTaskTime(taskcommon.TimeStart))

		it.SetTaskTime(taskcommon.TimeEnd, now)
		s.Equal(now, it.GetTaskTime(taskcommon.TimeEnd))
	})

	s.Run("state management", func() {
		it.SetState(indexpb.JobState_JobStateInProgress, "test reason")
		s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
		s.Equal("test reason", it.FailReason)
	})
}

func (s *indexTaskSuite) TestCreateTaskOnWorker() {
	t := &model.SegmentIndex{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		SegmentID:    s.segID,
		IndexID:      s.indexID,
		BuildID:      s.taskID,
		IndexState:   commonpb.IndexState_Unissued,
		NumRows:      65535,
	}
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:     "field1",
					FieldID:  s.fieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					},
				},
			},
		},
		Partitions: []int64{s.partID},
	}, nil)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().RootPath().Return("root")
	it := newIndexBuildTask(t, 1, s.mt, s.im, handler, cm, NewIndexEngineVersionManager())

	s.Run("task not exist in meta", func() {
		s.im.SegmentBuildInfo.buildID2SegmentIndex.Remove(s.taskID)
		cluster := session.NewMockCluster(s.T())
		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateNone, indexpb.JobState(it.IndexState))
	})

	s.Run("segment not healthy", func() {
		s.im.SegmentBuildInfo.buildID2SegmentIndex.Insert(s.taskID, &model.SegmentIndex{
			CollectionID: s.collID,
			PartitionID:  s.partID,
			SegmentID:    s.segID,
			IndexID:      s.indexID,
			BuildID:      s.taskID,
			IndexState:   commonpb.IndexState_Unissued,
			NumRows:      65535,
		})
		s.mt.Segments.Segments[s.segID].State = commonpb.SegmentState_Dropped
		cluster := session.NewMockCluster(s.T())
		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		// The task must reach a terminal state in meta, otherwise GC keeps the
		// SegmentIndex forever and every restart re-enqueues it.
		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		job, ok := s.im.GetIndexJob(s.taskID)
		s.True(ok)
		s.Equal(commonpb.IndexState_Failed, job.IndexState)
		s.Contains(job.FailReason, "segment")
	})

	s.Run("index not exist", func() {
		s.mt.Segments.Segments[s.segID].State = commonpb.SegmentState_Flushed
		s.im.Indexes[s.collID][s.indexID].IsDeleted = true
		defer func() {
			s.im.Indexes[s.collID][s.indexID].IsDeleted = false
		}()
		cluster := session.NewMockCluster(s.T())
		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		job, ok := s.im.GetIndexJob(s.taskID)
		s.True(ok)
		s.Equal(commonpb.IndexState_Failed, job.IndexState)
		s.Contains(job.FailReason, "index")
	})

	s.Run("update version failed", func() {
		it.SetState(indexpb.JobState_JobStateInit, "")
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		s.im.Catalog = catalogMock

		cluster := session.NewMockCluster(s.T())
		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("create job on worker failed", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)

		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("Update Inprogress failed", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil).Once()
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error")).Once()
		s.im.Catalog = catalogMock

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)

		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("successful creation", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock

		var placed taskcommon.Resource
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, _ *workerpb.CreateJobRequest, resource taskcommon.Resource) error {
				placed = resource
				return nil
			})

		charged := taskcommon.Resource{CPU: 7, Memory: 77 << 20}
		it.CreateTaskOnWorker(1, cluster, charged)
		s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
		s.Equal(charged, placed)
	})
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayMaxSimRequiresEnoughVectors() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)
	elementBytes := int64(dim * 4)

	tests := []struct {
		name              string
		metricType        string
		numRows           int64
		innerVectorCount  int64
		expectCreateIndex bool
		expectedState     indexpb.JobState
	}{
		{
			name:              "maxsim skips when inner vector count is below threshold",
			metricType:        "MAX_SIM_COSINE",
			numRows:           enoughRows,
			innerVectorCount:  0,
			expectCreateIndex: false,
			expectedState:     indexpb.JobState_JobStateFinished,
		},
		{
			name:              "maxsim skips when row count is below threshold",
			metricType:        "MAX_SIM_COSINE",
			numRows:           1023,
			innerVectorCount:  2048,
			expectCreateIndex: false,
			expectedState:     indexpb.JobState_JobStateFinished,
		},
		{
			name:              "maxsim builds when row count and inner vector count are enough",
			metricType:        "MAX_SIM_COSINE",
			numRows:           enoughRows,
			innerVectorCount:  2048,
			expectCreateIndex: true,
			expectedState:     indexpb.JobState_JobStateInProgress,
		},
		{
			name:              "element level metric skips when inner vector count is below threshold",
			metricType:        "COSINE",
			numRows:           enoughRows,
			innerVectorCount:  0,
			expectCreateIndex: false,
			expectedState:     indexpb.JobState_JobStateFinished,
		},
		{
			name:              "element level metric builds when inner vector count is enough",
			metricType:        "COSINE",
			numRows:           enoughRows,
			innerVectorCount:  2048,
			expectCreateIndex: true,
			expectedState:     indexpb.JobState_JobStateInProgress,
		},
		{
			name:              "element level metric builds when row count is below threshold but inner vector count is enough",
			metricType:        "COSINE",
			numRows:           1023,
			innerVectorCount:  2048,
			expectCreateIndex: true,
			expectedState:     indexpb.JobState_JobStateInProgress,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			catalog := catalogmocks.NewDataCoordCatalog(s.T())
			catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil).Maybe()

			mt := &meta.Meta{
				Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
				Segments: &meta.SegmentsInfo{
					Segments: map[int64]*meta.SegmentInfo{
						s.segID: {
							SegmentInfo: &datapb.SegmentInfo{
								ID:            s.segID,
								CollectionID:  s.collID,
								PartitionID:   s.partID,
								InsertChannel: "ch1",
								NumOfRows:     tc.numRows,
								State:         commonpb.SegmentState_Flushed,
								MaxRowNum:     tc.numRows,
								Level:         datapb.SegmentLevel_L2,
								Binlogs: []*datapb.FieldBinlog{{
									FieldID: s.fieldID,
									Binlogs: []*datapb.Binlog{{
										EntriesNum: tc.numRows,
										MemorySize: tc.numRows*4 + tc.innerVectorCount*elementBytes + 1,
									}},
								}},
							},
						},
					},
				},
				IndexCatalog: createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID),
			}
			im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
			mt.IndexCatalog = im
			im.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: tc.metricType},
			}
			im.Indexes[s.collID][s.indexID].TypeParams = []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
			}
			segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
			s.True(ok)
			segIndex.NumRows = tc.numRows

			field := &schemapb.FieldSchema{
				Name:        "array_vector",
				FieldID:     s.fieldID,
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
				},
			}
			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
				ID: s.collID,
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{field},
				},
				Partitions: []int64{s.partID},
			}, nil).Maybe()

			cm := mocks.NewChunkManager(s.T())
			cm.EXPECT().RootPath().Return("root").Maybe()

			it := newIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			cluster := session.NewMockCluster(s.T())
			if tc.expectCreateIndex {
				cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)
			}

			charged := taskcommon.Resource{CPU: 7, Memory: 77 << 20}
			it.CreateTaskOnWorker(1, cluster, charged)
			s.Equal(tc.expectedState, indexpb.JobState(it.IndexState))
		})
	}
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayEstimateFailureMarksFailed() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)

	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{
				s.segID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:            s.segID,
						CollectionID:  s.collID,
						PartitionID:   s.partID,
						InsertChannel: "ch1",
						NumOfRows:     enoughRows,
						State:         commonpb.SegmentState_Flushed,
						MaxRowNum:     enoughRows,
						Level:         datapb.SegmentLevel_L2,
					},
				},
			},
		},
		IndexCatalog: createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID),
	}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	im.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "HNSW"},
		{Key: common.MetricTypeKey, Value: "MAX_SIM_COSINE"},
	}
	segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.True(ok)
	segIndex.NumRows = enoughRows

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "array_vector",
					FieldID:     s.fieldID,
					DataType:    schemapb.DataType_ArrayOfVector,
					ElementType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
					},
				},
			},
		},
		Partitions: []int64{s.partID},
	}, nil)

	it := newIndexBuildTask(segIndex, 1, mt, im, handler, nil, NewIndexEngineVersionManager())
	it.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), it.GetTaskResource())

	s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
	s.Contains(it.FailReason, "failed to estimate vector array element count")
	s.Contains(it.FailReason, "count is unknown")
	s.Contains(it.FailReason, "vector array field binlog not found")
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayMissingBinlogOnStaleSchemaFakeFinishes() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)

	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{
				s.segID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:            s.segID,
						CollectionID:  s.collID,
						PartitionID:   s.partID,
						InsertChannel: "ch1",
						NumOfRows:     enoughRows,
						State:         commonpb.SegmentState_Flushed,
						MaxRowNum:     enoughRows,
						Level:         datapb.SegmentLevel_L2,
						SchemaVersion: 0,
					},
				},
			},
		},
		IndexCatalog: createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID),
	}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	im.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "HNSW"},
		{Key: common.MetricTypeKey, Value: "MAX_SIM_COSINE"},
	}
	segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.True(ok)
	segIndex.NumRows = enoughRows

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{
			Version: 1,
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "array_vector",
					FieldID:     s.fieldID,
					DataType:    schemapb.DataType_ArrayOfVector,
					ElementType: schemapb.DataType_FloatVector,
					Nullable:    true,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
					},
				},
			},
		},
		Partitions: []int64{s.partID},
	}, nil)

	it := newIndexBuildTask(segIndex, 1, mt, im, handler, nil, NewIndexEngineVersionManager())
	it.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), it.GetTaskResource())

	s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
	s.Equal("fake finished index success", it.FailReason)
}

func (s *indexTaskSuite) TestExternalVectorIndexNeedsWorker() {
	const rows = int64(10000)
	for _, tc := range []struct {
		name          string
		topLevel      bool
		schemaVersion int32
		binlogs       []*datapb.FieldBinlog
	}{
		{name: "added child before refresh", schemaVersion: 2, binlogs: []*datapb.FieldBinlog{{ChildFields: []int64{101}}}},
		{name: "refreshed child after restart and unrelated add", schemaVersion: 3},
		{name: "nullable top-level vector without null counts", topLevel: true, schemaVersion: 1},
	} {
		s.Run(tc.name, func() {
			ctx := s.T().Context()
			catalog := catalogmocks.NewDataCoordCatalog(s.T())
			catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)

			field := &schemapb.FieldSchema{
				FieldID: 102, Name: "items[vec]", ExternalField: "source[vec]", Nullable: true,
				DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			}
			schema := &schemapb.CollectionSchema{Version: tc.schemaVersion, ExternalSpec: `{"format":"parquet"}`}
			if tc.topLevel {
				field.Name, field.ExternalField, field.DataType = "vec", "vec", schemapb.DataType_FloatVector
				field.ElementType, field.ElementNullable = schemapb.DataType_None, false
				schema.Fields = []*schemapb.FieldSchema{field}
			} else {
				schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 100, Name: "items", ExternalField: "source", Fields: []*schemapb.FieldSchema{field}}}
			}

			im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, field.FieldID, s.taskID)
			im.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "COSINE"},
			}
			segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
			s.Require().True(ok)
			segIndex.NumRows = rows

			mt := &meta.Meta{
				Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
				Segments: &meta.SegmentsInfo{
					Segments: map[int64]*meta.SegmentInfo{
						s.segID: meta.NewSegmentInfo(&datapb.SegmentInfo{
							ID: s.segID, CollectionID: s.collID, PartitionID: s.partID, InsertChannel: "ch1",
							NumOfRows: rows, MaxRowNum: rows, Binlogs: tc.binlogs,
							State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
							StorageVersion: storage.StorageV3, SchemaVersion: tc.schemaVersion - 1,
							ManifestPath: packed.MarshalManifestPath("segment", 1),
						}),
					},
				},
				IndexCatalog: im,
			}

			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
				ID: s.collID, Schema: schema, Partitions: []int64{s.partID},
			}, nil)
			cm := mocks.NewChunkManager(s.T())
			cm.EXPECT().RootPath().Return("root").Maybe()
			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)

			build := newIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			admissionRows, checkOnWorker := effectiveIndexRows(mt.GetSegment(ctx, s.segID), rows, field, schema)
			s.Equal(rows, admissionRows)
			s.False(checkOnWorker)
			s.NotNil(build.prepareForWorker(ctx))
			build.CreateTaskOnWorker(1, cluster, taskcommon.Resource{CPU: 7, Memory: 77 << 20})
			s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(build.IndexState))
		})
	}
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayManifestBackedProceeds() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)

	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{
				s.segID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:            s.segID,
						CollectionID:  s.collID,
						PartitionID:   s.partID,
						InsertChannel: "ch1",
						NumOfRows:     enoughRows,
						State:         commonpb.SegmentState_Flushed,
						MaxRowNum:     enoughRows,
						Level:         datapb.SegmentLevel_L2,
						SchemaVersion: 1,
						// Recovered StorageV3 segment: empty in-memory Binlogs, but the
						// manifest is authoritative and the worker build reads it.
						StorageVersion: storage.StorageV3,
						ManifestPath:   "files/manifest/1/1",
					},
				},
			},
		},
		IndexCatalog: createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID),
	}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	im.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "HNSW"},
		{Key: common.MetricTypeKey, Value: "COSINE"},
	}
	segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.True(ok)
	segIndex.NumRows = enoughRows

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{
			Version: 1,
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "array_vector",
					FieldID:     s.fieldID,
					DataType:    schemapb.DataType_ArrayOfVector,
					ElementType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
					},
				},
			},
		},
		Partitions: []int64{s.partID},
	}, nil)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().RootPath().Return("root").Maybe()

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)

	it := newIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
	charged := taskcommon.Resource{CPU: 7, Memory: 77 << 20}
	it.CreateTaskOnWorker(1, cluster, charged)

	// Must proceed to the manifest-aware worker build, not fail or fake-finish.
	s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
}

func (s *indexTaskSuite) TestEstimateVectorArrayElementCountErrors() {
	field := &schemapb.FieldSchema{
		FieldID:     s.fieldID,
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}

	_, err := estimateVectorArrayElementCount(&datapb.SegmentInfo{}, field)
	s.Error(err)
	s.Contains(err.Error(), "vector array field binlog not found")

	fieldWithoutDim := &schemapb.FieldSchema{
		FieldID:     s.fieldID,
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
	}
	_, err = estimateVectorArrayElementCount(&datapb.SegmentInfo{
		Binlogs: []*datapb.FieldBinlog{{FieldID: s.fieldID}},
	}, fieldWithoutDim)
	s.Error(err)
	s.Contains(err.Error(), "invalid vector array dim")

	fieldWithUnsupportedElement := &schemapb.FieldSchema{
		FieldID:     s.fieldID,
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_SparseFloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	_, err = estimateVectorArrayElementCount(&datapb.SegmentInfo{
		Binlogs: []*datapb.FieldBinlog{{FieldID: s.fieldID}},
	}, fieldWithUnsupportedElement)
	s.Error(err)
	s.Contains(err.Error(), "unsupported vector array element type")
}

func (s *indexTaskSuite) TestEstimateVectorArrayElementCountForIndexBuild_ManifestBacked() {
	field := &schemapb.FieldSchema{
		FieldID:     s.fieldID,
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	schema := &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{field}}
	// A recovered StorageV3 segment reloads with empty in-memory Binlogs but an
	// authoritative ManifestPath. The element count cannot be derived from the
	// empty arrays, but the manifest-aware worker build reads it — so the
	// pre-check must not fail the task; it returns a manifest-backed estimate.
	segment := &datapb.SegmentInfo{
		ManifestPath:  "files/manifest/1/1",
		SchemaVersion: 1,
	}
	estimate, err := estimateVectorArrayElementCountForIndexBuild(segment, schema, field)
	s.NoError(err)
	s.True(estimate.manifestBacked)
	s.False(estimate.emptyOnStaleSchema)
}

func (s *indexTaskSuite) TestVectorArrayStaleSchemaWithPersistedMetadata() {
	child := &schemapb.FieldSchema{
		FieldID: s.fieldID, Name: "events[embedding]", DataType: schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
	}
	schema := &schemapb.CollectionSchema{
		Version: 2,
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			Name: "events", Fields: []*schemapb.FieldSchema{child},
		}},
	}
	withGroup := func(id int64, fields ...int64) *datapb.Statistics {
		return &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: id, FieldIds: fields}},
		}}
	}
	existing := vectorArrayElementCountEstimate{manifestBacked: true}
	added := vectorArrayElementCountEstimate{emptyOnStaleSchema: true}
	for _, tc := range []struct {
		name  string
		stats *datapb.Statistics
		want  vectorArrayElementCountEstimate
	}{
		{"zero nulls", &datapb.Statistics{NullCounts: map[int64]int64{s.fieldID: 0}}, existing},
		{"unknown count", &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: -1}}, existing},
		{"zero elements", &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 0}}, vectorArrayElementCountEstimate{}},
		{"group member", withGroup(10, 11, s.fieldID), existing},
		{"implicit single field", withGroup(s.fieldID), existing},
		{"group id collision", withGroup(s.fieldID, 11), added},
		{"new child", nil, added},
	} {
		s.Run(tc.name, func() {
			segment := &datapb.SegmentInfo{
				StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("segment", 1),
				SchemaVersion: 1, Stats: tc.stats,
			}
			got, err := estimateVectorArrayElementCountForIndexBuild(segment, schema, child)
			s.Require().NoError(err)
			s.Equal(tc.want, got)
		})
	}
}

func (s *indexTaskSuite) TestFieldSchemaForIndexBuildFollowsStructNullability() {
	for _, parentNullable := range []bool{false, true} {
		child := &schemapb.FieldSchema{
			FieldID: s.fieldID, Name: "events[embedding]", DataType: schemapb.DataType_ArrayOfVector,
			Nullable: !parentNullable,
		}
		schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			Name: "events", Nullable: parentNullable, Fields: []*schemapb.FieldSchema{child},
		}}}
		buildField := fieldSchemaForIndexBuild(schema, child)
		s.Equal(parentNullable, buildField.GetNullable())
		s.NotSame(child, buildField)
		s.Equal(!parentNullable, child.GetNullable())

		child.Nullable = parentNullable
		s.Same(child, fieldSchemaForIndexBuild(schema, child))
	}
	plain := &schemapb.FieldSchema{FieldID: s.fieldID + 1, Nullable: false}
	s.Same(plain, fieldSchemaForIndexBuild(&schemapb.CollectionSchema{}, plain))
}

func (s *indexTaskSuite) TestMissingVectorArraySubFieldOnStaleSchema() {
	child := &schemapb.FieldSchema{
		FieldID: s.fieldID, Name: "events[embedding]", DataType: schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
	}
	schema := &schemapb.CollectionSchema{
		Version: 2,
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			Name: "events", Nullable: false, Fields: []*schemapb.FieldSchema{child},
		}},
	}
	stale := &datapb.SegmentInfo{SchemaVersion: 1}
	s.True(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, stale, schema, child))
	estimate, err := estimateVectorArrayElementCountForIndexBuild(stale, schema, child)
	s.NoError(err)
	s.True(estimate.emptyOnStaleSchema)
	s.Zero(estimate.vectorCount)

	current := &datapb.SegmentInfo{SchemaVersion: 2}
	s.False(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, current, schema, child))
	s.False(isMissingVectorArrayFieldOnStaleSchema(fmt.Errorf("other failure"), stale, schema, child))
	s.False(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, nil, schema, child))
	// A non-element-nullable child cannot have been added by online schema
	// evolution. Its missing binlog is not evidence of an empty added field.
	child.ElementNullable = false
	s.False(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, stale, schema, child))
	// A whole nullable struct added after the segment was written: its old
	// rows are null struct rows, so the missing binlog is an empty field even
	// for a child that is not element-nullable.
	child.Nullable = true
	schema.StructArrayFields[0].Nullable = true
	s.True(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, stale, schema, child))
	child.ElementNullable = true
	s.True(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, stale, schema, child))

	// Top-level non-nullable fields retain the existing missing-binlog error.
	topLevel := &schemapb.FieldSchema{FieldID: s.fieldID + 1, DataType: schemapb.DataType_ArrayOfVector}
	s.False(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, stale, schema, topLevel))
	topLevel.Nullable = true
	s.True(isMissingVectorArrayFieldOnStaleSchema(errVectorArrayFieldBinlogNotFound, stale, schema, topLevel))
}

// A nullable struct added with AddCollectionStructField after a segment was
// flushed: its ordinary (not element-nullable) ArrayOfVector child has no
// binlog in that segment, and the index build must treat it as empty instead
// of failing the task.
func (s *indexTaskSuite) TestEstimateVectorArrayElementCountForAddedNullableStruct() {
	child := &schemapb.FieldSchema{
		FieldID: s.fieldID, Name: "events[embedding]", DataType: schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
	}
	schema := &schemapb.CollectionSchema{
		Version: 2,
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			Name: "events", Nullable: true, Fields: []*schemapb.FieldSchema{child},
		}},
	}
	stale := &datapb.SegmentInfo{SchemaVersion: 1}
	estimate, err := estimateVectorArrayElementCountForIndexBuild(stale, schema, child)
	s.NoError(err)
	s.True(estimate.emptyOnStaleSchema)
	s.Zero(estimate.vectorCount)

	// The segment-version and missing-binlog conditions still apply.
	current := &datapb.SegmentInfo{SchemaVersion: 2}
	_, err = estimateVectorArrayElementCountForIndexBuild(current, schema, child)
	s.ErrorIs(err, errVectorArrayFieldBinlogNotFound)
	s.False(isMissingVectorArrayFieldOnStaleSchema(fmt.Errorf("other failure"), stale, schema, child))
}

func (s *indexTaskSuite) TestPrepareJobRequestElementNullableVersionChange() {
	im := createIndexMetaWithSegment(catalogmocks.NewDataCoordCatalog(s.T()), s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	job, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.Require().True(ok)
	child := &schemapb.FieldSchema{
		Name: "events[score]", FieldID: s.fieldID,
		DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true,
	}
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{Name: "events", Fields: []*schemapb.FieldSchema{child}},
			},
		},
	}, nil)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().RootPath().Return("root")
	versions := NewIndexEngineVersionManager()
	it := newIndexBuildTask(job, 1, &meta.Meta{IndexCatalog: im}, im, handler, cm, versions)
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: s.segID, CollectionID: s.collID, PartitionID: s.partID, NumOfRows: 4}}
	params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "BITMAP"}}
	const minVersion = common.MinScalarIndexVersionForElementNullable
	for _, version := range []int32{minVersion, minVersion - 1, minVersion} {
		versions.AddNode(&sessionutil.Session{SessionRaw: sessionutil.SessionRaw{
			ServerID: 1,
			ScalarIndexEngineVersion: sessionutil.IndexEngineVersion{
				CurrentIndexVersion: version, MaximumIndexVersion: version,
			},
		}})
		req, err := it.prepareJobRequest(context.Background(), segment, job, params, "BITMAP")
		if version < minVersion {
			s.ErrorIs(err, merr.ErrServiceNotReady)
			s.Nil(req)
			continue
		}
		s.Require().NoError(err)
		s.Equal(version, req.GetCurrentScalarIndexVersion())
		s.True(req.GetField().GetElementNullable())
	}
}

func (s *indexTaskSuite) TestPrepareJobRequestUsesNullableStructArrayParentForSubField() {
	const dim = 128

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
	}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.True(ok)

	childField := &schemapb.FieldSchema{
		Name:        "events[embedding]",
		FieldID:     s.fieldID,
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)},
		},
	}
	schema := &schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				Name:     "events",
				FieldID:  100,
				Nullable: true,
				Fields:   []*schemapb.FieldSchema{childField},
			},
		},
	}

	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
		ID:         s.collID,
		Schema:     schema,
		Partitions: []int64{s.partID},
	}, nil)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().RootPath().Return("root")

	it := newIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
	req, err := it.prepareJobRequest(
		context.Background(),
		&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:           s.segID,
			CollectionID: s.collID,
			PartitionID:  s.partID,
			NumOfRows:    4,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: s.fieldID, Binlogs: []*datapb.Binlog{{MemorySize: 4096, LogSize: 128}}},
				{FieldID: s.fieldID + 1, Binlogs: []*datapb.Binlog{{MemorySize: 8192, LogSize: 256}}},
			},
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("segment", 7),
		}},
		segIndex,
		[]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "MAX_SIM_COSINE"},
		},
		"HNSW",
	)

	s.Require().NoError(err)
	s.Equal(int64(4096), req.GetFieldSize())
	s.Equal("root/"+common.SegmentIndexV0Path, req.GetIndexFilePrefix())
	s.Equal(segIndex.IndexStorePathVersion, req.GetIndexStorePathVersion())
	s.True(req.GetField().GetNullable())
	s.False(childField.GetNullable())
	s.NotSame(childField, req.GetField())
}

func (s *indexTaskSuite) TestPrepareJobRequestRecoveredVectorArray() {
	mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo]()}
	field := &schemapb.FieldSchema{
		FieldID: s.fieldID, DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
	}
	mt.Collections.Insert(s.collID, &meta.CollectionInfo{
		ID: s.collID, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}},
	})
	job := &model.SegmentIndex{CollectionID: s.collID, IndexID: s.indexID, NumRows: 100}
	it := newIndexBuildTask(job, 1, mt, s.im, meta.NewMockHandlerWithMeta(mt), storage.NewLocalChunkManager(), NewIndexEngineVersionManager())
	params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}}
	committed := packed.MarshalManifestPath("segment", 1)
	for _, tc := range []struct {
		name, manifest                 string
		fieldSize, readBasis, wantSize int64
	}{
		{"read basis first", committed, 4096, 1024, 1024},
		{"field size fallback", committed, 4096, 0, 4096},
		{"no positive size", committed, 0, -1, 0},
		{"uncommitted", packed.MarshalManifestPath("segment", packed.ManifestEarliest), 4096, 1024, 0},
		{"empty base", packed.MarshalManifestPath("", 1), 4096, 1024, 0},
		{"malformed", "invalid", 4096, 1024, 0},
	} {
		s.Run(tc.name, func() {
			defer mockey.Mock(taskresource.IndexFieldSizes).Return(tc.fieldSize, tc.readBasis).Build().UnPatch()
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: s.segID, CollectionID: s.collID, StorageVersion: storage.StorageV3,
				ManifestPath: tc.manifest, NumOfRows: job.NumRows,
			}}
			req, err := it.prepareJobRequest(context.Background(), segment, job, params, "DISKANN")
			s.Require().NoError(err)
			s.Empty(segment.GetBinlogs())
			s.Empty(req.GetDataIds())
			s.Equal(tc.manifest, req.GetManifest())
			s.Equal(tc.readBasis, req.GetReadBasisBytes())
			s.Equal(tc.fieldSize, req.GetFieldSize())
			if tc.wantSize == 0 {
				s.Empty(req.GetInsertLogs())
				return
			}
			s.Require().Len(req.GetInsertLogs(), 1)
			log := req.GetInsertLogs()[0]
			s.Equal(s.fieldID, log.GetFieldID())
			s.Equal([]*datapb.Binlog{{MemorySize: tc.wantSize}}, log.GetBinlogs())
		})
	}
}

func (s *indexTaskSuite) TestQueryTaskOnWorker() {
	t := &model.SegmentIndex{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		SegmentID:    s.segID,
		IndexID:      s.indexID,
		BuildID:      s.taskID,
		IndexState:   commonpb.IndexState_InProgress,
	}
	it := newIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)
	it.NodeID = 1
	s.Run("worker not found", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(nil, merr.ErrNodeNotFound)
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)
		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("query failed", func() {
		it.SetState(indexpb.JobState_JobStateInProgress, "")
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error"))
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)
		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("task finished", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock

		it.SetState(indexpb.JobState_JobStateInProgress, "")
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(&workerpb.IndexJobResults{
			Results: []*workerpb.IndexTaskInfo{{
				BuildID: s.taskID,
				State:   commonpb.IndexState_Finished,
			}},
		}, nil)

		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
	})

	s.Run("return retry", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock

		it.SetState(indexpb.JobState_JobStateInProgress, "")
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(&workerpb.IndexJobResults{
			Results: []*workerpb.IndexTaskInfo{{
				BuildID:    s.taskID,
				State:      commonpb.IndexState_Retry,
				FailReason: "mock error",
			}},
		}, nil)
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)

		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
		s.Equal("mock error", it.FailReason)
	})

	s.Run("return none", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock

		it.SetState(indexpb.JobState_JobStateInProgress, "")
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(&workerpb.IndexJobResults{
			Results: []*workerpb.IndexTaskInfo{{
				BuildID: s.taskID,
				State:   commonpb.IndexState_IndexStateNone,
			}},
		}, nil)
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)

		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("worker does not have task", func() {
		catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
		catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		s.im.Catalog = catalogMock

		it.SetState(indexpb.JobState_JobStateInProgress, "")
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(&workerpb.IndexJobResults{}, nil)

		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})
}

// newInProgressTaskWithMeta builds an isolated meta whose only index task is
// InProgress on worker 1, so tests can drop its index/segment without leaking
// state into the shared suite meta.
func (s *indexTaskSuite) newInProgressTaskWithMeta(catalog *catalogmocks.DataCoordCatalog) (*indexBuildTask, *meta.Meta) {
	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](),
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{
				s.segID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:           s.segID,
						CollectionID: s.collID,
						PartitionID:  s.partID,
						NumOfRows:    65535,
						State:        commonpb.SegmentState_Flushed,
					},
				},
			},
		},
		IndexCatalog: createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID),
	}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	// Mutate the stored record in place: GetIndexJob returns a clone.
	job, ok := im.SegmentBuildInfo.buildID2SegmentIndex.Get(s.taskID)
	s.Require().True(ok)
	job.IndexState = commonpb.IndexState_InProgress
	job.NodeID = 1
	it := newIndexBuildTask(model.CloneSegmentIndex(job), 1, mt, im, nil, nil, nil)
	return it, mt
}

func (s *indexTaskSuite) TestQueryTaskOnWorkerAbortsWhenTargetDropped() {
	assertMetaState := func(im *IndexMeta, state commonpb.IndexState) *model.SegmentIndex {
		job, ok := im.GetIndexJob(s.taskID)
		s.Require().True(ok)
		s.Equal(state, job.IndexState)
		return job
	}

	s.Run("index dropped", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		it, _ := s.newInProgressTaskWithMeta(catalog)
		it.indexMeta.Indexes[s.collID][s.indexID].IsDeleted = true

		// No QueryIndex expectation: the dropped target is detected before
		// polling the worker, and the job is canceled before meta is written.
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		job := assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
		s.Contains(job.FailReason, "index")
	})

	s.Run("segment dropped", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		it, mt := s.newInProgressTaskWithMeta(catalog)
		mt.Segments.Segments[s.segID].State = commonpb.SegmentState_Dropped

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		job := assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
		s.Contains(job.FailReason, "segment")
	})

	s.Run("segment removed from meta", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		it, mt := s.newInProgressTaskWithMeta(catalog)
		delete(mt.Segments.Segments, s.segID)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
	})

	s.Run("worker node gone counts as dropped", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
		it, _ := s.newInProgressTaskWithMeta(catalog)
		it.indexMeta.Indexes[s.collID][s.indexID].IsDeleted = true

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(merr.ErrNodeNotFound)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
	})

	s.Run("drop on worker failed keeps task retryable", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		it, _ := s.newInProgressTaskWithMeta(catalog)
		it.indexMeta.Indexes[s.collID][s.indexID].IsDeleted = true

		// No AlterSegmentIndexes expectation: nothing may be persisted while
		// the worker has not acknowledged the cancellation.
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(fmt.Errorf("rpc error"))
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
		assertMetaState(it.indexMeta, commonpb.IndexState_InProgress)
	})

	s.Run("meta update failed keeps task in progress", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		it, _ := s.newInProgressTaskWithMeta(catalog)
		it.indexMeta.Indexes[s.collID][s.indexID].IsDeleted = true

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil)
		it.QueryTaskOnWorker(cluster)

		// Left for the next check round; the drop is idempotent.
		s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
		assertMetaState(it.indexMeta, commonpb.IndexState_InProgress)
	})

	s.Run("live target still polls worker", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		it, _ := s.newInProgressTaskWithMeta(catalog)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(mock.Anything, mock.Anything).Return(&workerpb.IndexJobResults{
			Results: []*workerpb.IndexTaskInfo{{BuildID: s.taskID, State: commonpb.IndexState_InProgress}},
		}, nil)
		it.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
	})
}

func (s *indexTaskSuite) TestDropTaskOnWorker() {
	t := &model.SegmentIndex{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		SegmentID:    s.segID,
		IndexID:      s.indexID,
		BuildID:      s.taskID,
		IndexState:   commonpb.IndexState_Unissued,
	}
	it := newIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)
	it.NodeID = 1

	s.Run("worker not found", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		it.DropTaskOnWorker(cluster)
	})

	s.Run("drop failed", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		it.DropTaskOnWorker(cluster)
	})

	s.Run("drop success", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)
		it.DropTaskOnWorker(cluster)
	})
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerNullableVectorEffectiveRows() {
	const numRows = int64(65535)
	collection := &meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:     "field1",
					FieldID:  s.fieldID,
					DataType: schemapb.DataType_FloatVector,
					Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					},
				},
			},
		},
		Partitions: []int64{s.partID},
	}
	s.mt.AddCollection(collection)
	newTask := func(rows int64) *indexBuildTask {
		t := &model.SegmentIndex{
			CollectionID: s.collID,
			PartitionID:  s.partID,
			SegmentID:    s.segID,
			IndexID:      s.indexID,
			BuildID:      s.taskID,
			IndexState:   commonpb.IndexState_Unissued,
			NumRows:      rows,
		}
		s.im.SegmentBuildInfo.buildID2SegmentIndex.Insert(s.taskID, t)
		cm := mocks.NewChunkManager(s.T())
		cm.EXPECT().RootPath().Return("root").Maybe()
		return newIndexBuildTask(t, 1, s.mt, s.im, meta.NewMockHandlerWithMeta(s.mt), cm, NewIndexEngineVersionManager())
	}

	s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
	defer func() { s.mt.Segments.GetSegment(s.segID).Stats = nil }()

	threshold := Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.GetAsInt64()
	cases := []struct {
		name          string
		nullCounts    map[int64]int64
		rows          int64
		wantBuild     bool
		wantWorkerMin int64
	}{
		{
			name:          "missing stats delegate at threshold",
			rows:          threshold,
			wantBuild:     true,
			wantWorkerMin: threshold,
		},
		{
			name:          "missing field in partial stats delegates",
			nullCounts:    map[int64]int64{s.fieldID + 1: 0},
			rows:          numRows,
			wantBuild:     true,
			wantWorkerMin: threshold,
		},
		{
			name: "missing stats below total row threshold skips build",
			rows: threshold - 1,
		},
		// Field present with zero nulls: all rows valid, full build.
		{
			name:       "field present zero nulls builds",
			rows:       numRows,
			nullCounts: map[int64]int64{s.fieldID: 0},
			wantBuild:  true,
		},
		// Field present, almost all null: effectiveRows below threshold.
		{
			name:       "field mostly null skips build",
			rows:       numRows,
			nullCounts: map[int64]int64{s.fieldID: numRows - 100},
			wantBuild:  false,
		},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.mt.Segments.GetSegment(s.segID).Stats = &datapb.Statistics{
				NullCounts: tc.nullCounts,
			}
			catalogMock := catalogmocks.NewDataCoordCatalog(s.T())
			catalogMock.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
			s.im.Catalog = catalogMock

			cluster := session.NewMockCluster(s.T())
			if tc.wantBuild {
				cluster.EXPECT().CreateIndex(mock.Anything, mock.MatchedBy(func(req *workerpb.CreateJobRequest) bool {
					return req.GetNumRows() == tc.rows && req.GetMinEffectiveRows() == tc.wantWorkerMin
				}), mock.Anything).Return(nil).Once()
			}
			// No CreateIndex expectation for skip cases:
			// mockery will fail the test if it is called unexpectedly.

			it := newTask(tc.rows)
			s.Equal(!tc.wantBuild, it.CanCompleteOnCoordinator())
			it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
			if tc.wantBuild {
				s.Equal(
					indexpb.JobState_JobStateInProgress,
					indexpb.JobState(it.IndexState),
				)
			} else {
				s.Equal(
					indexpb.JobState_JobStateFinished,
					indexpb.JobState(it.IndexState),
				)
			}
		})
	}
}

func (s *indexTaskSuite) TestSetJobInfo() {
	t := &model.SegmentIndex{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		SegmentID:    s.segID,
		IndexID:      s.indexID,
		BuildID:      s.taskID,
		IndexState:   commonpb.IndexState_Unissued,
	}
	it := newIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)
	result := &workerpb.IndexTaskInfo{
		BuildID: s.taskID,
		State:   commonpb.IndexState_Finished,
	}

	s.Run("save index result failed", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		s.im.Catalog = catalog
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		err := it.setJobInfo(result)
		s.Error(err)
	})

	s.Run("successful update", func() {
		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		s.im.Catalog = catalog
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)

		err := it.setJobInfo(result)
		s.NoError(err)
		s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
	})
}

// An element-nullable VectorArray uses the valid element count recorded in
// the segment Statistics for the minimum-vector check; segments without the
// count keep the binlog-size estimate.
func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayUsesValidElementCount() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)
	elementBytes := int64(dim * 4)
	estimateBytes := func(vectors int64) int64 { return enoughRows*5 + vectors*elementBytes + 1 }

	tests := []struct {
		name              string
		elementNullable   bool
		binlogVectors     int64 // vectors the byte-size estimate sees, -1 for no binlogs
		stats             *datapb.Statistics
		manifest          bool
		expectCreateIndex bool
	}{
		{
			name:            "few valid elements fake-finish although the estimate is large",
			elementNullable: true, binlogVectors: 4096,
			stats: &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 10}},
		},
		{
			name:            "enough valid elements build although the estimate is small",
			elementNullable: true, binlogVectors: 0,
			stats:             &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 4096}},
			expectCreateIndex: true,
		},
		{
			name:            "segment without the count falls back to the estimate",
			elementNullable: true, binlogVectors: 4096,
			stats:             &datapb.Statistics{NullCounts: map[int64]int64{s.fieldID: 0}},
			expectCreateIndex: true,
		},
		{
			name:            "recovered StorageV3 segment uses the count from Statistics",
			elementNullable: true, binlogVectors: -1, manifest: true,
			stats: &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 10}},
		},
		{
			name:          "recovered non element-nullable field below threshold",
			binlogVectors: -1, manifest: true,
			stats: &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 10}},
		},
		{
			name:          "recovered non element-nullable field above threshold",
			binlogVectors: -1, manifest: true,
			stats:             &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 4096}},
			expectCreateIndex: true,
		},
		{
			name:            "non element-nullable field keeps the estimate",
			elementNullable: false, binlogVectors: 4096,
			stats:             &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 10}},
			expectCreateIndex: true,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			catalog := catalogmocks.NewDataCoordCatalog(s.T())
			catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil).Maybe()

			info := &datapb.SegmentInfo{
				ID:            s.segID,
				CollectionID:  s.collID,
				PartitionID:   s.partID,
				InsertChannel: "ch1",
				NumOfRows:     enoughRows,
				State:         commonpb.SegmentState_Flushed,
				MaxRowNum:     enoughRows,
				Level:         datapb.SegmentLevel_L2,
				SchemaVersion: 1,
				Stats:         tc.stats,
			}
			if tc.binlogVectors >= 0 {
				info.Binlogs = []*datapb.FieldBinlog{{
					FieldID: s.fieldID,
					Binlogs: []*datapb.Binlog{{EntriesNum: enoughRows, MemorySize: estimateBytes(tc.binlogVectors)}},
				}}
			}
			if tc.manifest {
				info.StorageVersion = storage.StorageV3
				info.ManifestPath = packed.MarshalManifestPath("segment", 1)
			}
			im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
			mt := &meta.Meta{
				Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](), Segments: meta.NewSegmentsInfo(), IndexCatalog: im,
			}
			mt.Segments.SetSegment(s.segID, &meta.SegmentInfo{SegmentInfo: info})
			im.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "COSINE"},
			}
			segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
			s.True(ok)
			segIndex.NumRows = enoughRows

			field := &schemapb.FieldSchema{
				Name:            "s[vec]",
				FieldID:         s.fieldID,
				DataType:        schemapb.DataType_ArrayOfVector,
				ElementType:     schemapb.DataType_FloatVector,
				Nullable:        true,
				ElementNullable: tc.elementNullable,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)}},
			}
			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
				ID: s.collID,
				Schema: &schemapb.CollectionSchema{
					Version: 1,
					StructArrayFields: []*schemapb.StructArrayFieldSchema{{
						FieldID: s.fieldID - 1, Name: "s", Nullable: true, Fields: []*schemapb.FieldSchema{field},
					}},
				},
				Partitions: []int64{s.partID},
			}, nil).Maybe()
			cm := mocks.NewChunkManager(s.T())
			cm.EXPECT().RootPath().Return("root").Maybe()

			cluster := session.NewMockCluster(s.T())
			if tc.expectCreateIndex {
				cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)
			}
			it := newIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
			if tc.expectCreateIndex {
				s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
			} else {
				s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
			}
		})
	}
}
