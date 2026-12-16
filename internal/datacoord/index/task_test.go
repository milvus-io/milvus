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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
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
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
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

	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()
	segments := meta.NewSegmentsInfo(metacache.NewMetaStore(nil))
	segments.SetSegment(s.segID, &meta.SegmentInfo{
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
	})
	s.im = createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	s.mt = &meta.Meta{
		// A real meta always has a collection cache; task pricing reads it.
		MetaStore: metacache.NewMetaStore(nil),
		Segments:  segments,
	}
	s.mt.IndexCatalog = s.im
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
	it := NewIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)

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
	it := NewIndexBuildTask(t, 1, s.mt, s.im, handler, cm, NewIndexEngineVersionManager())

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
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped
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
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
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
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(fmt.Errorf("mock error"))
		s.im.Catalog = catalogMock

		cluster := session.NewMockCluster(s.T())
		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("create job on worker failed", func() {
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		s.im.Catalog = catalogMock
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)

		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("Update Inprogress failed", func() {
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(fmt.Errorf("mock error")).Once()
		s.im.Catalog = catalogMock

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		cluster.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil)

		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, indexpb.JobState(it.IndexState))
	})

	s.Run("successful creation", func() {
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
		// The dispatch ships exactly what the scheduler placed the task on.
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
			catalog := catalogmocks.NewGenericCatalog(s.T())
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()

			mt := &meta.Meta{
				// A real meta always has a collection cache; task pricing reads it.
				MetaStore: metacache.NewMetaStore(nil),
				Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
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
				}),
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

			it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			cluster := session.NewMockCluster(s.T())
			if tc.expectCreateIndex {
				cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil)
			}

			it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
			s.Equal(tc.expectedState, indexpb.JobState(it.IndexState))
		})
	}
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayEstimateFailureMarksFailed() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)

	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)

	mt := &meta.Meta{
		// A real meta always has a collection cache; task pricing reads it.
		MetaStore: metacache.NewMetaStore(nil),
		Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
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
		}),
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

	it := NewIndexBuildTask(segIndex, 1, mt, im, handler, nil, NewIndexEngineVersionManager())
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

	ctx := s.T().Context()
	mt, dm, err := NewMemoryMetaWithIndex(s.T())
	s.Require().NoError(err)
	im := dm.IndexMeta
	s.Require().True(im.UsesSegmentSummaries())
	s.Require().NoError(mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: s.segID, CollectionID: s.collID, PartitionID: s.partID,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		StorageVersion: storage.StorageV2, NumOfRows: enoughRows,
	})))
	s.Require().NoError(im.CreateIndex(ctx, &model.Index{
		CollectionID: s.collID, FieldID: s.fieldID, IndexID: s.indexID,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "MAX_SIM_COSINE"},
		},
	}))
	segIndex := &model.SegmentIndex{
		CollectionID: s.collID, PartitionID: s.partID, SegmentID: s.segID,
		IndexID: s.indexID, BuildID: s.taskID, NumRows: enoughRows,
	}
	s.Require().NoError(im.AddSegmentIndex(ctx, segIndex))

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

	it := NewIndexBuildTask(segIndex, 1, mt, im, handler, nil, NewIndexEngineVersionManager())
	it.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), it.GetTaskResource())

	s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
	s.Equal("fake finished index success", it.FailReason)
	rows, err := metastore.ListSegmentIndexes(ctx, mt.Catalog, s.collID)
	s.Require().NoError(err)
	s.Require().Len(rows, 1)
	s.Equal(s.taskID, rows[0].BuildID)
	s.Equal(commonpb.IndexState_Finished, rows[0].IndexState)
	s.Empty(rows[0].IndexFileKeys)
	s.Equal("fake finished index success", rows[0].FailReason)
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
			mt, dm, err := NewMemoryMetaWithIndex(s.T())
			s.Require().NoError(err)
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
			mt.AddCollection(&meta.CollectionInfo{ID: s.collID, Schema: schema})
			s.Require().NoError(mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: s.segID, CollectionID: s.collID, PartitionID: s.partID, NumOfRows: rows, Binlogs: tc.binlogs,
				State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
				SchemaVersion: tc.schemaVersion - 1, ManifestPath: packed.MarshalManifestPath("segment", 1),
			})))
			indexMeta := dm.IndexMeta
			s.Require().NoError(indexMeta.CreateIndex(ctx, &model.Index{
				CollectionID: s.collID, FieldID: field.FieldID, IndexID: s.indexID,
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}, {Key: common.MetricTypeKey, Value: "COSINE"}},
			}))
			job := &model.SegmentIndex{CollectionID: s.collID, PartitionID: s.partID, SegmentID: s.segID, IndexID: s.indexID, BuildID: s.taskID, NumRows: rows}
			s.Require().NoError(indexMeta.AddSegmentIndex(ctx, job))
			build := NewIndexBuildTask(job, 1, mt, indexMeta, meta.NewMockHandlerWithMeta(mt), nil, NewIndexEngineVersionManager())
			admissionRows, checkOnWorker := effectiveIndexRows(mt.GetSegment(ctx, s.segID), rows, field, schema)
			s.Equal(rows, admissionRows)
			s.False(checkOnWorker)
			s.False(build.CanCompleteOnCoordinator())
			s.NotNil(build.prepareForWorker(ctx))
			s.Equal(task.LocalNeedsWorker, build.CompleteOnCoordinator(ctx, nil))
		})
	}
}

func (s *indexTaskSuite) TestCreateTaskOnWorkerVectorArrayManifestBackedProceeds() {
	const (
		dim        = 128
		enoughRows = int64(10000)
	)

	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)

	mt := &meta.Meta{
		// A real meta always has a collection cache; task pricing reads it.
		MetaStore: metacache.NewMetaStore(nil),
		Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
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
		}),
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

	it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
	it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())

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
	im := createIndexMetaWithSegment(catalogmocks.NewGenericCatalog(s.T()), s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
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
	it := NewIndexBuildTask(job, 1, &meta.Meta{IndexCatalog: im}, im, handler, cm, versions)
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

	catalog := catalogmocks.NewGenericCatalog(s.T())
	mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.True(ok)
	segIndex.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	base := fmt.Sprintf("/local/legacy/insert_log/%d/%d/%d", s.collID, s.partID, s.segID)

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

	it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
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
			ManifestPath:   packed.MarshalManifestPath(base, 7),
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
	s.Equal(fmt.Sprintf("%s/_index/%d/%d", base, s.taskID, segIndex.IndexVersion+1), req.GetIndexFilePrefix())
	s.Equal(segIndex.IndexStorePathVersion, req.GetIndexStorePathVersion())
	s.True(req.GetField().GetNullable())
	s.False(childField.GetNullable())
	s.NotSame(childField, req.GetField())
}

func (s *indexTaskSuite) TestPrepareJobRequestFiltersRuntimeOnlyBuildParams() {
	catalog := catalogmocks.NewGenericCatalog(s.T())
	mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	index := im.Indexes[s.collID][s.indexID]
	index.TypeParams = []*commonpb.KeyValuePair{
		{Key: common.DimKey, Value: "128"},
		{Key: common.MmapEnabledKey, Value: "true"},
		{Key: common.IndexOffsetCacheEnabledKey, Value: "true"},
		{Key: common.WarmupKey, Value: common.WarmupDisable},
		{Key: common.EvictableKey, Value: "false"},
	}
	index.IndexParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "HNSW"},
		{Key: common.MetricTypeKey, Value: "L2"},
		{Key: "M", Value: "16"},
		{Key: common.MmapEnabledKey, Value: "true"},
		{Key: common.IndexOffsetCacheEnabledKey, Value: "true"},
		{Key: common.WarmupKey, Value: common.WarmupDisable},
		{Key: common.EvictableKey, Value: "false"},
	}
	index.UserIndexParams = []*commonpb.KeyValuePair{
		{Key: common.EvictableKey, Value: "false"},
	}

	segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
	s.True(ok)
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
		ID: s.collID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			FieldID:  s.fieldID,
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
		}}},
		Partitions: []int64{s.partID},
	}, nil)
	cm := mocks.NewChunkManager(s.T())
	cm.EXPECT().RootPath().Return("root")

	it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
	req, err := it.prepareJobRequest(context.Background(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           s.segID,
		CollectionID: s.collID,
		PartitionID:  s.partID,
		NumOfRows:    100,
	}}, segIndex, im.GetIndexParams(s.collID, s.indexID), "HNSW")

	s.NoError(err)
	requestIndexParams := funcutil.KeyValuePair2Map(req.GetIndexParams())
	requestTypeParams := funcutil.KeyValuePair2Map(req.GetTypeParams())
	s.Equal("HNSW", requestIndexParams[common.IndexTypeKey])
	s.Equal("L2", requestIndexParams[common.MetricTypeKey])
	s.Equal("16", requestIndexParams["M"])
	s.Contains(requestIndexParams, common.IndexNonEncoding)
	s.Equal("128", requestTypeParams[common.DimKey])
	for _, key := range []string{
		common.MmapEnabledKey,
		common.IndexOffsetCacheEnabledKey,
		common.WarmupKey,
		common.EvictableKey,
	} {
		s.NotContains(requestIndexParams, key)
		s.NotContains(requestTypeParams, key)
	}

	s.Contains(funcutil.KeyValuePair2Map(index.IndexParams), common.EvictableKey)
	s.Contains(funcutil.KeyValuePair2Map(index.TypeParams), common.EvictableKey)
	s.Equal("false", funcutil.KeyValuePair2Map(index.UserIndexParams)[common.EvictableKey])
}

func (s *indexTaskSuite) TestPrepareJobRequestSynthesizesArrayOfVectorInsertLogsForCommittedV3() {
	const (
		dim        = 128
		numRows    = int64(10000)
		fieldBytes = int64(512 << 20)
		// Without any recorded size, the schema estimate assumes ten vectors per row.
		schemaEstimate = numRows * 10 * dim * 4
	)
	base := fmt.Sprintf("/local/v3/insert_log/%d/%d/%d", s.collID, s.partID, s.segID)
	committedManifest := packed.MarshalManifestPath(base, 1)
	uncommittedManifest := packed.MarshalManifestPath(base, packed.ManifestEarliest)

	groupStats := &datapb.Statistics{
		LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{
				{GroupId: s.fieldID, FieldIds: []int64{s.fieldID}, MemorySize: fieldBytes},
			},
		},
	}

	existingBinlogs := []*datapb.FieldBinlog{{
		FieldID: s.fieldID,
		Binlogs: []*datapb.Binlog{{LogID: 42, MemorySize: 12345}},
	}}

	tests := []struct {
		name               string
		dataType           schemapb.DataType
		segment            *datapb.SegmentInfo
		expectedReadBasis  int64
		expectedFieldSize  int64
		expectedInsertLogs []*datapb.FieldBinlog
	}{
		{
			name:     "committed V3 ArrayOfVector empty binlogs uses the column group size",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   committedManifest,
				Stats:          groupStats,
			},
			expectedReadBasis: fieldBytes,
			expectedFieldSize: fieldBytes,
			expectedInsertLogs: []*datapb.FieldBinlog{{
				FieldID: s.fieldID,
				Binlogs: []*datapb.Binlog{{MemorySize: fieldBytes}},
			}},
		},
		{
			name:     "committed V3 ArrayOfVector empty binlogs without recorded sizes uses the schema estimate",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   committedManifest,
				Stats:          &datapb.Statistics{},
			},
			expectedReadBasis: schemaEstimate,
			expectedFieldSize: 0,
			expectedInsertLogs: []*datapb.FieldBinlog{{
				FieldID: s.fieldID,
				Binlogs: []*datapb.Binlog{{MemorySize: schemaEstimate}},
			}},
		},
		{
			name:     "uncommitted V3 manifest does not synthesize insertLogs",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   uncommittedManifest,
				Stats: &datapb.Statistics{
					LoadResource: &datapb.LoadResourceStatistics{
						ColumnGroups: []*datapb.ColumnGroupStatistics{
							{GroupId: s.fieldID, FieldIds: []int64{s.fieldID}, MemorySize: fieldBytes},
						},
					},
				},
			},
			expectedReadBasis:  fieldBytes,
			expectedFieldSize:  fieldBytes,
			expectedInsertLogs: nil,
		},
		{
			name:     "V3 empty manifest does not synthesize insertLogs",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   "",
				Stats: &datapb.Statistics{
					LoadResource: &datapb.LoadResourceStatistics{
						ColumnGroups: []*datapb.ColumnGroupStatistics{
							{GroupId: s.fieldID, FieldIds: []int64{s.fieldID}, MemorySize: fieldBytes},
						},
					},
				},
			},
			expectedReadBasis:  fieldBytes,
			expectedFieldSize:  fieldBytes,
			expectedInsertLogs: nil,
		},
		{
			name:     "non-V3 segment with manifest does not synthesize insertLogs",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV2,
				ManifestPath:   committedManifest,
				Stats: &datapb.Statistics{
					LoadResource: &datapb.LoadResourceStatistics{
						ColumnGroups: []*datapb.ColumnGroupStatistics{
							{GroupId: s.fieldID, FieldIds: []int64{s.fieldID}, MemorySize: fieldBytes},
						},
					},
				},
			},
			expectedReadBasis:  fieldBytes,
			expectedFieldSize:  fieldBytes,
			expectedInsertLogs: nil,
		},
		{
			name:     "non-ArrayOfVector field does not synthesize insertLogs",
			dataType: schemapb.DataType_FloatVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   committedManifest,
				Stats:          groupStats,
			},
			expectedReadBasis:  numRows * dim * 4,
			expectedFieldSize:  fieldBytes,
			expectedInsertLogs: nil,
		},
		{
			name:     "non-empty insertLogs keeps original binlogs unchanged",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				NumOfRows:      numRows,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   committedManifest,
				Binlogs:        existingBinlogs,
				Stats:          groupStats,
			},
			expectedReadBasis:  12345,
			expectedFieldSize:  12345,
			expectedInsertLogs: existingBinlogs,
		},
		{
			name:     "zero readBasis and zero fieldSize does not synthesize zero-size binlog",
			dataType: schemapb.DataType_ArrayOfVector,
			segment: &datapb.SegmentInfo{
				ID:             s.segID,
				CollectionID:   s.collID,
				PartitionID:    s.partID,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   committedManifest,
				Stats:          &datapb.Statistics{},
			},
			expectedReadBasis:  0,
			expectedFieldSize:  0,
			expectedInsertLogs: nil,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			catalog := catalogmocks.NewGenericCatalog(s.T())
			mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
			im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
			mt.IndexCatalog = im
			segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
			s.Require().True(ok)
			segIndex.NumRows = numRows

			field := &schemapb.FieldSchema{
				Name:       "vec",
				FieldID:    s.fieldID,
				DataType:   tc.dataType,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)}},
			}
			if tc.dataType == schemapb.DataType_ArrayOfVector {
				field.ElementType = schemapb.DataType_FloatVector
			}

			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
				ID:         s.collID,
				Schema:     &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}},
				Partitions: []int64{s.partID},
			}, nil)
			cm := mocks.NewChunkManager(s.T())
			cm.EXPECT().RootPath().Return("root")

			it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			req, err := it.prepareJobRequest(
				context.Background(),
				meta.NewSegmentInfo(tc.segment),
				segIndex,
				[]*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "DISKANN"},
					{Key: common.MetricTypeKey, Value: "MAX_SIM_COSINE"},
				},
				"DISKANN",
			)
			s.Require().NoError(err)
			s.Equal(tc.expectedReadBasis, req.GetReadBasisBytes())
			s.Equal(tc.expectedFieldSize, req.GetFieldSize())
			if tc.expectedInsertLogs == nil {
				s.Empty(req.GetInsertLogs())
			} else {
				s.Require().Len(req.GetInsertLogs(), len(tc.expectedInsertLogs))
				for i, want := range tc.expectedInsertLogs {
					got := req.GetInsertLogs()[i]
					s.Equal(want.GetFieldID(), got.GetFieldID())
					s.Require().Len(got.GetBinlogs(), len(want.GetBinlogs()))
					for j, wantBinlog := range want.GetBinlogs() {
						s.Equal(wantBinlog.GetMemorySize(), got.GetBinlogs()[j].GetMemorySize())
						s.Equal(wantBinlog.GetLogPath(), got.GetBinlogs()[j].GetLogPath())
						s.Equal(wantBinlog.GetLogID(), got.GetBinlogs()[j].GetLogID())
					}
				}
			}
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
	it := NewIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)
	it.NodeID = 1
	s.Run("worker not found", func() {
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
		catalogMock := catalogmocks.NewGenericCatalog(s.T())
		catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
func (s *indexTaskSuite) newInProgressTaskWithMeta(catalog *catalogmocks.GenericCatalog) (*indexBuildTask, *meta.Meta) {
	mt := &meta.Meta{
		// A real meta always has a collection cache; task pricing reads it.
		MetaStore: metacache.NewMetaStore(nil),
		Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
			s.segID: {
				SegmentInfo: &datapb.SegmentInfo{
					ID:           s.segID,
					CollectionID: s.collID,
					PartitionID:  s.partID,
					NumOfRows:    65535,
					State:        commonpb.SegmentState_Flushed,
				},
			},
		}),
	}
	im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
	mt.IndexCatalog = im
	// Mutate the stored record in place: GetIndexJob returns a clone.
	job, ok := im.SegmentBuildInfo.buildID2SegmentIndex.Get(s.taskID)
	s.Require().True(ok)
	job.IndexState = commonpb.IndexState_InProgress
	job.NodeID = 1
	it := NewIndexBuildTask(model.CloneSegmentIndex(job), 1, mt, im, nil, nil, nil)
	return it, mt
}

func (s *indexTaskSuite) TestPublishFailedWorkerResultAfterRecovery() {
	catalog := catalogmocks.NewGenericCatalog(s.T())
	build, _ := s.newInProgressTaskWithMeta(catalog)
	build.SetState(taskcommon.Retry, "")
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryIndex(build.NodeID, mock.Anything).Return(&workerpb.IndexJobResults{
		Results: []*workerpb.IndexTaskInfo{{
			BuildID: s.taskID, State: commonpb.IndexState_Failed, FailReason: "build failed",
		}},
	}, nil).Twice()
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(merr.ErrServiceUnavailable).Once()
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()

	publish := build.QueryTaskForPublication(cluster)
	s.Require().NotNil(publish)
	catalog.AssertNotCalled(s.T(), "Update", mock.Anything, mock.Anything)
	publish()
	s.Equal(taskcommon.InProgress, build.GetTaskState())
	publish = build.QueryTaskForPublication(cluster)
	s.Require().NotNil(publish)
	publish()
	s.Equal(taskcommon.Failed, build.GetTaskState())
	s.Equal("build failed", build.FailReason)
}

func (s *indexTaskSuite) TestPublishRetryErrorClassification() {
	cases := []struct {
		name          string
		err           error
		expectedState taskcommon.State
	}{
		{
			name:          "transient service unavailable flips Retry to InProgress",
			err:           merr.ErrServiceUnavailable,
			expectedState: taskcommon.InProgress,
		},
		{
			name:          "transient etcd leader changed flips Retry to InProgress",
			err:           merr.WrapErrIoFailedErr(rpctypes.ErrLeaderChanged, "execute etcd txn failed"),
			expectedState: taskcommon.InProgress,
		},
		{
			name:          "transient deadline exceeded flips Retry to InProgress",
			err:           context.DeadlineExceeded,
			expectedState: taskcommon.InProgress,
		},
		{
			name:          "transient io throttle flips Retry to InProgress",
			err:           merr.ErrIoTooManyRequests,
			expectedState: taskcommon.InProgress,
		},
		{
			name:          "unrecoverable wrapped error preserves Retry",
			err:           retry.Unrecoverable(merr.ErrServiceUnavailable),
			expectedState: taskcommon.Retry,
		},
		{
			name:          "permanent service internal preserves Retry",
			err:           merr.WrapErrServiceInternalMsg("unusable manifest index entry"),
			expectedState: taskcommon.Retry,
		},
		{
			name:          "input error preserves Retry",
			err:           merr.WrapErrParameterInvalidMsg("invalid path version"),
			expectedState: taskcommon.Retry,
		},
		{
			name:          "data integrity error preserves Retry",
			err:           merr.WrapErrDataIntegrityMsg("manifest required"),
			expectedState: taskcommon.Retry,
		},
		{
			name:          "non-retryable io permission denied preserves Retry",
			err:           merr.ErrIoPermissionDenied,
			expectedState: taskcommon.Retry,
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			catalog := catalogmocks.NewGenericCatalog(s.T())
			build, _ := s.newInProgressTaskWithMeta(catalog)
			build.SetState(taskcommon.Retry, "")

			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().QueryIndex(build.NodeID, mock.Anything).Return(&workerpb.IndexJobResults{
				Results: []*workerpb.IndexTaskInfo{{
					BuildID: s.taskID, State: commonpb.IndexState_Failed, FailReason: "build failed",
				}},
			}, nil).Once()
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(tc.err).Once()

			publish := build.QueryTaskForPublication(cluster)
			s.Require().NotNil(publish)
			publish()
			s.Equal(tc.expectedState, build.GetTaskState())
		})
	}

	s.Run("indexUnknown during async publish preserves Retry", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		build, _ := s.newInProgressTaskWithMeta(catalog)
		build.SetState(taskcommon.Retry, "")
		// Configure a JSON-cast index definition so indexKindByID inspects collection schema.
		build.indexMeta.Indexes[s.collID][s.indexID].IndexParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "INVERTED"},
			{Key: common.JSONCastTypeKey, Value: "JSON"},
		}
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: s.fieldID, DataType: schemapb.DataType_VarChar}},
		}
		build.indexMeta.SetCollectionSchemaGetter(func(int64) *schemapb.CollectionSchema { return schema })

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryIndex(build.NodeID, mock.Anything).Return(&workerpb.IndexJobResults{
			Results: []*workerpb.IndexTaskInfo{{
				BuildID: s.taskID, State: commonpb.IndexState_Finished, IndexFileKeys: []string{"file1"},
			}},
		}, nil).Once()

		publish := build.QueryTaskForPublication(cluster)
		s.Require().NotNil(publish)

		// Schema becomes unavailable before async publish runs, triggering indexUnknown.
		schema = nil
		publish()
		s.Equal(taskcommon.Retry, build.GetTaskState())
	})
}

func (s *indexTaskSuite) TestQueryTaskOnWorkerAbortsWhenTargetDropped() {
	assertMetaState := func(im *IndexMeta, state commonpb.IndexState) *model.SegmentIndex {
		job, ok := im.GetIndexJob(s.taskID)
		s.Require().True(ok)
		s.Equal(state, job.IndexState)
		return job
	}

	s.Run("index dropped before recovery", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		it, mt := s.newInProgressTaskWithMeta(catalog)
		it.indexMeta.Indexes[s.collID][s.indexID].IsDeleted = true

		var recovered *indexBuildTask
		scheduler := task.NewMockGlobalScheduler(s.T())
		scheduler.EXPECT().Enqueue(mock.Anything).Run(func(enqueued task.Task) {
			recovered = enqueued.(*indexBuildTask)
		}).Once()
		NewIndexInspector(context.Background(), nil, mt, it.indexMeta, scheduler, nil, nil, nil, nil).reloadFromMeta()
		s.Require().NotNil(recovered)

		// The scheduler can cancel the recovered job before persisting a
		// terminal state that makes it eligible for GC.
		cluster := session.NewMockCluster(s.T())
		drop := cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil).Once()
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Once().NotBefore(drop)
		recovered.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(recovered.IndexState))
		job := assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
		s.Contains(job.FailReason, "index")
	})

	s.Run("segment dropped", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		it, mt := s.newInProgressTaskWithMeta(catalog)
		mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		job := assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
		s.Contains(job.FailReason, "segment")
	})

	s.Run("segment removed from meta", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		it, mt := s.newInProgressTaskWithMeta(catalog)
		mt.Segments.DropSegment(s.segID)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(nil)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
	})

	s.Run("worker node gone counts as dropped", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		it, _ := s.newInProgressTaskWithMeta(catalog)
		it.indexMeta.Indexes[s.collID][s.indexID].IsDeleted = true

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropIndex(int64(1), s.taskID).Return(merr.ErrNodeNotFound)
		it.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateFailed, indexpb.JobState(it.IndexState))
		assertMetaState(it.indexMeta, commonpb.IndexState_Failed)
	})

	s.Run("drop on worker failed keeps task retryable", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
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
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(fmt.Errorf("mock error"))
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
		catalog := catalogmocks.NewGenericCatalog(s.T())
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
	it := NewIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)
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
	mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil), Segments: s.mt.Segments, IndexCatalog: s.im}
	mt.AddCollection(collection)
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
		return NewIndexBuildTask(t, 1, mt, s.im, meta.NewMockHandlerWithMeta(mt), cm, NewIndexEngineVersionManager())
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
			catalogMock := catalogmocks.NewGenericCatalog(s.T())
			catalogMock.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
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
	it := NewIndexBuildTask(t, 1, s.mt, s.im, nil, nil, nil)
	result := &workerpb.IndexTaskInfo{
		BuildID: s.taskID,
		State:   commonpb.IndexState_Finished,
	}

	s.Run("save index result failed", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.im.Catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(fmt.Errorf("mock error"))
		err := it.SetJobInfo(result)
		s.Error(err)
	})

	s.Run("successful update", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.im.Catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)

		err := it.SetJobInfo(result)
		s.NoError(err)
		s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
	})
}

func (s *indexTaskSuite) TestPrepareJobRequestArraySortSoftwareGate() {
	ResetJSONVersionTargets(s.T())
	gate := &Params.DataCoordCfg.EnableArraySortIndex
	previousGate := gate.GetValue()
	s.T().Cleanup(func() { s.NoError(Params.Save(gate.Key, previousGate)) })

	for _, dataType := range []schemapb.DataType{schemapb.DataType_Array, schemapb.DataType_JSON, schemapb.DataType_FloatVector} {
		for _, savedGate := range []string{"", "true", "false"} {
			s.Run(dataType.String()+"/saved="+savedGate, func() {
				catalog := catalogmocks.NewGenericCatalog(s.T())
				im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
				mt := &meta.Meta{IndexCatalog: im}
				segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
				s.Require().True(ok)
				indexType := "HYBRID"
				if dataType == schemapb.DataType_FloatVector {
					indexType = "FLAT"
				}
				definition := im.Indexes[s.collID][s.indexID]
				definition.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}}
				definition.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}
				if savedGate != "" && dataType != schemapb.DataType_FloatVector {
					// A saved or user-supplied value in either bag must not bypass
					// the current coordinator gate. C++ merges type params last.
					definition.IndexParams = append(definition.IndexParams, &commonpb.KeyValuePair{Key: enableArraySortIndexKey, Value: savedGate})
					definition.TypeParams = append(definition.TypeParams, &commonpb.KeyValuePair{Key: enableArraySortIndexKey, Value: savedGate})
				}
				field := &schemapb.FieldSchema{
					Name: "values", FieldID: s.fieldID, DataType: dataType,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				}
				if dataType == schemapb.DataType_Array {
					field.ElementType = schemapb.DataType_Int64
				}
				handler := meta.NewNMockHandler(s.T())
				handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
					ID: s.collID, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}},
				}, nil)
				cm := mocks.NewChunkManager(s.T())
				cm.EXPECT().RootPath().Return("root")
				versions := JSONArrayVersionManager(s.T(), common.CurrentScalarIndexEngineVersion)
				it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, versions)
				segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
					ID: s.segID, CollectionID: s.collID, PartitionID: s.partID, NumOfRows: 4,
				}}
				// Reuse the same existing index definition across an upgrade and
				// an explicit disable. Each new segment/retry resolves the gate anew.
				for _, currentGate := range []string{"false", "true", "false"} {
					s.Require().NoError(Params.Save(gate.Key, currentGate))
					req, err := it.prepareJobRequest(context.Background(), segment, segIndex,
						im.GetIndexParams(s.collID, s.indexID), indexType)
					s.Require().NoError(err)
					value, err := GetIndexParam(req.GetIndexParams(), enableArraySortIndexKey)
					if dataType == schemapb.DataType_FloatVector {
						s.Error(err, "do not send an unknown scalar option to Knowhere")
					} else {
						s.NoError(err)
						s.Equal(currentGate, value)
						count := 0
						for _, param := range req.GetIndexParams() {
							if param.GetKey() == enableArraySortIndexKey {
								count++
							}
						}
						s.Equal(1, count)
					}
					_, err = GetIndexParam(req.GetTypeParams(), enableArraySortIndexKey)
					s.Error(err, "schema params must not override the coordinator gate")
					s.Equal(common.CurrentScalarIndexEngineVersion, req.GetCurrentScalarIndexVersion())
					for _, params := range [][]*commonpb.KeyValuePair{definition.IndexParams, definition.TypeParams} {
						value, err := GetIndexParam(params, enableArraySortIndexKey)
						if savedGate == "" || dataType == schemapb.DataType_FloatVector {
							s.Error(err)
						} else {
							s.NoError(err)
							s.Equal(savedGate, value, "build-time override must not mutate saved metadata")
						}
					}
				}
			})
		}
	}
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
			name:            "non element-nullable field keeps the estimate",
			elementNullable: false, binlogVectors: 4096,
			stats:             &datapb.Statistics{ValidElementCounts: map[int64]int64{s.fieldID: 10}},
			expectCreateIndex: true,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			catalog := catalogmocks.NewGenericCatalog(s.T())
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()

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
				info.ManifestPath = "files/manifest/1/1"
			}
			mt := &meta.Meta{
				// A real meta always has a collection cache; task pricing reads it.
				MetaStore: metacache.NewMetaStore(nil),
				Segments:  meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{s.segID: {SegmentInfo: info}}),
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
			it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
			if tc.expectCreateIndex {
				s.Equal(indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
			} else {
				s.Equal(indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
			}
		})
	}
}

func TestPKLookupEmptyWorkerResultAcrossRestart(t *testing.T) {
	t.Run("empty_on_fourth_attempt", func(t *testing.T) { checkEmptyPKLookup(t, false) })
	t.Run("ordinary_retry_on_fourth_attempt", func(t *testing.T) { checkEmptyPKLookup(t, true) })
}

func checkEmptyPKLookup(t *testing.T, transient bool) {
	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	coll := &meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}}
	mt.AddCollection(coll)
	require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, NumOfRows: 1, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
	})))
	row := &model.SegmentIndex{CollectionID: 1, PartitionID: 2, SegmentID: 3, BuildID: 4, IndexID: -100, IndexType: "STL_SORT", NumRows: 1}
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(t.Context(), row))
	cluster := session.NewMockCluster(t)
	empty := &workerpb.IndexJobResults{Results: []*workerpb.IndexTaskInfo{{BuildID: 4, State: commonpb.IndexState_Finished}}}
	cluster.EXPECT().QueryIndex(int64(5), mock.Anything).Return(empty, nil).Times(3)
	cluster.EXPECT().DropIndex(int64(5), int64(4)).Return(nil).Times(3)
	dispatch := func() *indexBuildTask {
		record, ok := dm.IndexMeta.GetIndexJob(4)
		require.True(t, ok)
		build := NewIndexBuildTask(record, 1, mt, dm.IndexMeta, nil, nil, nil)
		require.NoError(t, build.UpdateTaskVersion(5))
		require.NoError(t, build.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, ""))
		return build
	}
	poll := func() *indexBuildTask {
		build := dispatch()
		build.QueryTaskOnWorker(cluster)
		require.False(t, dm.IndexMeta.GetPKLookupIndexReady(1, 3, 100))
		return build
	}
	for range 3 {
		require.Equal(t, commonpb.IndexState_Unissued, poll().IndexState)
	}
	mt, dm = BootMetaForRestart(t, mt.Catalog, 1)
	mt.AddCollection(coll)
	if transient {
		cluster.EXPECT().DropIndex(int64(5), int64(4)).Return(nil).Once()
		cluster.EXPECT().QueryIndex(int64(5), mock.Anything).Return(&workerpb.IndexJobResults{Results: []*workerpb.IndexTaskInfo{
			{BuildID: 4, State: commonpb.IndexState_Retry},
		}}, nil).Once()
		require.Equal(t, commonpb.IndexState_Unissued, poll().IndexState)
	}
	build := dispatch()
	if !transient {
		require.EqualValues(t, 4, build.IndexVersion)
	}
	// An uncommitted failure must remain retryable on the same attempt.
	cluster.EXPECT().QueryIndex(int64(5), mock.Anything).Return(empty, nil).Times(2)
	original := dm.IndexMeta.Catalog
	rejecting := catalogmocks.NewGenericCatalog(t)
	rejecting.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(merr.ErrServiceUnavailable).Once()
	dm.IndexMeta.Catalog = rejecting
	build.QueryTaskOnWorker(cluster)
	dm.IndexMeta.Catalog = original
	require.Equal(t, commonpb.IndexState_InProgress, build.IndexState)
	_, failed := dm.IndexMeta.GetPKLookupIndexFailure(1, 3, 100)
	require.False(t, failed)
	require.False(t, dm.IndexMeta.GetPKLookupIndexReady(1, 3, 100))
	build.QueryTaskOnWorker(cluster)
	require.Equal(t, commonpb.IndexState_Failed, build.IndexState)
	mt, dm = BootMetaForRestart(t, mt.Catalog, 1)
	mt.AddCollection(coll)
	reason, failed := dm.IndexMeta.GetPKLookupIndexFailure(1, 3, 100)
	require.True(t, failed)
	require.Contains(t, reason, "no artifact")
	require.Empty(t, UnindexedSegmentsForTest(t.Context(), mt, dm.IndexMeta))
}

func TestEstimateVectorArrayElementCountStaleSchemaWithPersistedMetadata(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Version: 2,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 103, Name: "unrelated_added", DataType: schemapb.DataType_Int64, Nullable: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID:  101,
				Name:     "nullable_struct",
				Nullable: true,
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:         102,
						Name:            "vec_arr",
						DataType:        schemapb.DataType_ArrayOfVector,
						ElementType:     schemapb.DataType_FloatVector,
						ElementNullable: false,
						TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
					},
				},
			},
		},
	}
	vecArrayField := schema.StructArrayFields[0].Fields[0]
	manifest := `{"ver":1,"base_path":"files/insert_log/1/2/3"}`

	assertCreateIndexDispatch := func(t *testing.T, seg *datapb.SegmentInfo, expectCreateIndex bool) {
		t.Helper()
		const (
			collID  = int64(1)
			partID  = int64(2)
			indexID = int64(50)
			buildID = int64(60)
		)
		segClone := proto.Clone(seg).(*datapb.SegmentInfo)
		segClone.CollectionID = collID
		segClone.PartitionID = partID
		segClone.InsertChannel = "ch1"
		segClone.State = commonpb.SegmentState_Flushed
		segClone.MaxRowNum = segClone.GetNumOfRows()
		segClone.Level = datapb.SegmentLevel_L2
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()
		mt := &meta.Meta{
			MetaStore: metacache.NewMetaStore(nil),
			Segments:  meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{segClone.GetID(): {SegmentInfo: segClone}}),
		}
		im := createIndexMetaWithSegment(catalog, collID, partID, segClone.GetID(), indexID, vecArrayField.GetFieldID(), buildID)
		mt.IndexCatalog = im
		im.Indexes[collID][indexID].IndexParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
		}
		segIndex, ok := im.SegmentBuildInfo.Get(buildID)
		require.True(t, ok)
		segIndex.NumRows = segClone.GetNumOfRows()

		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, collID).Return(&meta.CollectionInfo{
			ID:         collID,
			Schema:     schema,
			Partitions: []int64{partID},
		}, nil).Maybe()
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root").Maybe()

		cluster := session.NewMockCluster(t)
		if expectCreateIndex {
			cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(1)
		}
		it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
		it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
		if expectCreateIndex {
			require.Equal(t, indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
			cluster.AssertNumberOfCalls(t, "CreateIndex", 1)
		} else {
			require.Equal(t, indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
			cluster.AssertNumberOfCalls(t, "CreateIndex", 0)
		}
	}

	t.Run("existing ArrayOfVector in nullable struct with NullCounts zero proceeds to manifest build", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID:             10,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifest,
			SchemaVersion:  1, // lags collection schema due to unrelated column 103
			NumOfRows:      2000,
			Binlogs:        nil, // cleared by V3 normalization
			Stats: &datapb.Statistics{
				NullCounts: map[int64]int64{102: 0},
			},
		}
		est, err := estimateVectorArrayElementCountForIndexBuild(seg, schema, vecArrayField)
		require.NoError(t, err)
		require.False(t, est.emptyOnStaleSchema, "existing ArrayOfVector must not fake-finish on stale schema")
		require.True(t, est.manifestBacked)
		assertCreateIndexDispatch(t, seg, true)
	})

	t.Run("existing ArrayOfVector in nullable struct with LoadResource column group proceeds to manifest build", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID:             11,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifest,
			SchemaVersion:  1,
			NumOfRows:      2000,
			Binlogs:        nil,
			Stats: &datapb.Statistics{
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100, 102}, MemorySize: 4096},
					},
				},
			},
		}
		est, err := estimateVectorArrayElementCountForIndexBuild(seg, schema, vecArrayField)
		require.NoError(t, err)
		require.False(t, est.emptyOnStaleSchema)
		require.True(t, est.manifestBacked)
		assertCreateIndexDispatch(t, seg, true)
	})

	t.Run("truly newly added missing ArrayOfVector in nullable struct stays emptyOnStaleSchema", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID:             12,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifest,
			SchemaVersion:  1,
			NumOfRows:      2000,
			Binlogs:        nil,
			Stats: &datapb.Statistics{
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: 1024},
					},
				},
			},
		}
		est, err := estimateVectorArrayElementCountForIndexBuild(seg, schema, vecArrayField)
		require.NoError(t, err)
		require.True(t, est.emptyOnStaleSchema, "truly missing added column must still report emptyOnStaleSchema")
		require.False(t, est.manifestBacked)
		assertCreateIndexDispatch(t, seg, false)
	})

	t.Run("column group GroupId colliding with missing fieldID when FieldIds is non-empty stays missing", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID:             13,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifest,
			SchemaVersion:  1,
			NumOfRows:      2000,
			Binlogs:        nil,
			Stats: &datapb.Statistics{
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						// GroupId happens to equal target missing fieldID 102, but FieldIds only lists 100.
						{GroupId: 102, FieldIds: []int64{100}, MemorySize: 1024},
					},
				},
			},
		}
		est, err := estimateVectorArrayElementCountForIndexBuild(seg, schema, vecArrayField)
		require.NoError(t, err)
		require.True(t, est.emptyOnStaleSchema, "sequential GroupId collision must not treat missing field as present")
		require.False(t, est.manifestBacked)
		assertCreateIndexDispatch(t, seg, false)
	})
}

func TestVectorArrayNonElementNullableThresholdAfterV3Normalization(t *testing.T) {
	const (
		collID  = int64(1)
		partID  = int64(2)
		indexID = int64(50)
		buildID = int64(60)
		fieldID = int64(102)
		dim     = 128
	)
	makeSchema := func(nullable bool) (*schemapb.CollectionSchema, *schemapb.FieldSchema) {
		vecArrayField := &schemapb.FieldSchema{
			FieldID:         fieldID,
			Name:            "s[vec]",
			DataType:        schemapb.DataType_ArrayOfVector,
			ElementType:     schemapb.DataType_FloatVector,
			Nullable:        nullable,
			ElementNullable: false,
			TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: fmt.Sprintf("%d", dim)}},
		}
		schema := &schemapb.CollectionSchema{
			Name:    "vec_array_v3_threshold",
			Version: 1,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				FieldID:  101,
				Name:     "s",
				Nullable: nullable,
				Fields:   []*schemapb.FieldSchema{vecArrayField},
			}},
		}
		return schema, vecArrayField
	}
	manifest := `{"ver":1,"base_path":"files/insert_log/1/2/10"}`
	const (
		tinyMemBytes                   = int64(5164)
		compressedSnapshotMemBytes     = int64(65536) // e.g. 1024 duplicate vectors compressed on snapshot restore
		legacyNullableAtThreshMemBytes = int64(528644)
	)

	tests := []struct {
		name               string
		nullable           bool
		isSorted           bool
		omitBinlogs        bool
		numRows            int64
		stats              *datapb.Statistics
		wantVectorCount    int64
		wantManifestBacked bool
		expectCreateIndex  bool
	}{
		{
			name:     "exact zero ValidElementCounts overrides large MemorySize and skips CreateIndex",
			nullable: true,
			numRows:  1024,
			stats: &datapb.Statistics{
				InsertBinlogCount:  1,
				ValidElementCounts: map[int64]int64{fieldID: 0},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: fieldID, FieldIds: []int64{fieldID}, MemorySize: legacyNullableAtThreshMemBytes},
					},
				},
			},
			wantVectorCount:    0,
			wantManifestBacked: false,
			expectCreateIndex:  false,
		},
		{
			name:     "exact below-threshold ValidElementCounts overrides large MemorySize and skips CreateIndex",
			nullable: true,
			numRows:  1024,
			stats: &datapb.Statistics{
				InsertBinlogCount:  1,
				ValidElementCounts: map[int64]int64{fieldID: 10},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: fieldID, FieldIds: []int64{fieldID}, MemorySize: legacyNullableAtThreshMemBytes},
					},
				},
			},
			wantVectorCount:    10,
			wantManifestBacked: false,
			expectCreateIndex:  false,
		},
		{
			name:     "exact at-threshold ValidElementCounts overrides tiny MemorySize without manifestBacked and dispatches CreateIndex",
			nullable: true,
			numRows:  1024,
			stats: &datapb.Statistics{
				InsertBinlogCount:  1,
				ValidElementCounts: map[int64]int64{fieldID: 1024},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: fieldID, FieldIds: []int64{fieldID}, MemorySize: tinyMemBytes},
					},
				},
			},
			wantVectorCount:    1024,
			wantManifestBacked: false,
			expectCreateIndex:  true,
		},
		{
			name:     "historical snapshot-restored IsSorted segment with compressed 65536B MemorySize and no ValidElementCounts falls back to manifestBacked and dispatches CreateIndex",
			nullable: false,
			isSorted: true,
			numRows:  1024,
			stats: &datapb.Statistics{
				InsertBinlogCount: 1,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{100}, MemorySize: 8192},
						{GroupId: fieldID, FieldIds: []int64{fieldID}, MemorySize: compressedSnapshotMemBytes},
					},
				},
			},
			wantVectorCount:    0,
			wantManifestBacked: true,
			expectCreateIndex:  true,
		},
		{
			name:     "old 9bf8e19ec9 nullable reload with 1024 rows and 528644B single-column group falls back to manifestBacked and dispatches CreateIndex",
			nullable: true,
			numRows:  1024,
			stats: &datapb.Statistics{
				InsertBinlogCount: 1,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: fieldID, FieldIds: []int64{fieldID}, MemorySize: legacyNullableAtThreshMemBytes},
					},
				},
			},
			wantVectorCount:    0,
			wantManifestBacked: true,
			expectCreateIndex:  true,
		},
		{
			name:        "unknown count with no LoadResource groups falls back to manifestBacked and dispatches CreateIndex",
			nullable:    false,
			omitBinlogs: true,
			numRows:     10,
			stats: &datapb.Statistics{
				InsertBinlogCount: 1,
			},
			wantVectorCount:    0,
			wantManifestBacked: true,
			expectCreateIndex:  true,
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			schema, vecArrayField := makeSchema(tc.nullable)
			segID := int64(200 + i)
			// Publish through real metacache.PutSegment so normalizeWith clears V3 Binlogs.
			ms := metacache.NewMetaStore(nil)
			ms.PutCollection(&meta.CollectionInfo{
				ID:         collID,
				Schema:     schema,
				Partitions: []int64{partID},
			})
			published := &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				InsertChannel:  "ch1",
				NumOfRows:      tc.numRows,
				MaxRowNum:      tc.numRows,
				State:          commonpb.SegmentState_Flushed,
				Level:          datapb.SegmentLevel_L2,
				IsSorted:       tc.isSorted,
				StorageVersion: storage.StorageV3,
				ManifestPath:   manifest,
				SchemaVersion:  1,
				Stats:          tc.stats,
			}
			if !tc.omitBinlogs {
				published.Binlogs = []*datapb.FieldBinlog{{
					FieldID:     fieldID,
					ChildFields: []int64{fieldID},
					Binlogs:     []*datapb.Binlog{{LogID: 1, EntriesNum: tc.numRows, MemorySize: tinyMemBytes}},
				}}
			}
			ms.PutSegment(published)
			cached, ok := ms.GetSegment(segID)
			require.True(t, ok)
			require.Empty(t, cached.GetBinlogs(), "real metacache normalization must clear V3 Binlogs")

			// Direct helper assertions on (vectorCount, manifestBacked, emptyOnStaleSchema)
			// ensure qualifying exact cases do not pass accidentally via manifestBacked.
			est, err := estimateVectorArrayElementCountForIndexBuild(cached, schema, vecArrayField)
			require.NoError(t, err)
			require.Equal(t, tc.wantVectorCount, est.vectorCount)
			require.Equal(t, tc.wantManifestBacked, est.manifestBacked)
			require.False(t, est.emptyOnStaleSchema)

			catalog := catalogmocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()
			mt := &meta.Meta{
				MetaStore: ms,
				Segments:  meta.NewSegmentsInfo(ms),
			}
			im := createIndexMetaWithSegment(catalog, collID, partID, segID, indexID, fieldID, buildID)
			mt.IndexCatalog = im
			im.Indexes[collID][indexID].IndexParams = []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "COSINE"},
			}
			segIndex, ok := im.SegmentBuildInfo.Get(buildID)
			require.True(t, ok)
			segIndex.NumRows = tc.numRows

			handler := meta.NewNMockHandler(t)
			handler.EXPECT().GetCollection(mock.Anything, collID).Return(&meta.CollectionInfo{
				ID:         collID,
				Schema:     schema,
				Partitions: []int64{partID},
			}, nil).Maybe()
			cm := mocks.NewChunkManager(t)
			cm.EXPECT().RootPath().Return("root").Maybe()

			cluster := session.NewMockCluster(t)
			if tc.expectCreateIndex {
				cluster.EXPECT().CreateIndex(mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(1)
			}
			it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			it.CreateTaskOnWorker(1, cluster, it.GetTaskResource())
			if tc.expectCreateIndex {
				require.Equal(t, indexpb.JobState_JobStateInProgress, indexpb.JobState(it.IndexState))
				cluster.AssertNumberOfCalls(t, "CreateIndex", 1)
			} else {
				require.Equal(t, indexpb.JobState_JobStateFinished, indexpb.JobState(it.IndexState))
				cluster.AssertNumberOfCalls(t, "CreateIndex", 0)
			}
		})
	}
}

func (s *indexTaskSuite) TestPrepareJobRequestDiskANNSearchCachePrecedence() {
	genericCacheKey := "knowhere.DISKANN.build.search_cache_budget_gb_ratio"
	for _, key := range []string{
		Params.KnowhereConfig.Enable.Key,
		Params.AutoIndexConfig.Enable.Key,
		Params.AutoIndexConfig.ExtraParams.Key,
		Params.CommonCfg.SearchCacheBudgetGBRatio.Key,
		genericCacheKey,
	} {
		k := key
		s.T().Cleanup(func() { _ = Params.Reset(k) })
	}
	s.Require().NoError(Params.Save(Params.KnowhereConfig.Enable.Key, "true"))
	s.Require().NoError(Params.Save(genericCacheKey, "0.1"))
	s.Require().NoError(Params.Save(Params.CommonCfg.SearchCacheBudgetGBRatio.Key, "0.25"))
	s.Require().NoError(Params.Save(Params.AutoIndexConfig.ExtraParams.Key, `{"prepare_ratio":"{\"search_cache_budget_gb\":0.225}"}`))

	for _, tc := range []struct {
		name   string
		auto   bool
		stored []*commonpb.KeyValuePair
		want   string
	}{
		{"legacy missing prefers common over knowhere YAML", false, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}}, "0.250000"},
		{"existing non-empty value preserved uncapped", false, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}, {Key: indexparams.SearchCacheBudgetRatioKey, Value: "0.5"}}, "0.5"},
		{"AutoIndex overrides existing value", true, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}, {Key: indexparams.SearchCacheBudgetRatioKey, Value: "0.5"}}, "0.225000"},
	} {
		s.Run(tc.name, func() {
			s.Require().NoError(Params.Save(Params.AutoIndexConfig.Enable.Key, strconv.FormatBool(tc.auto)))

			catalog := catalogmocks.NewGenericCatalog(s.T())
			im := createIndexMetaWithSegment(catalog, s.collID, s.partID, s.segID, s.indexID, s.fieldID, s.taskID)
			mt := &meta.Meta{IndexCatalog: im}
			segIndex, ok := im.SegmentBuildInfo.Get(s.taskID)
			s.Require().True(ok)
			def := im.Indexes[s.collID][s.indexID]
			def.IndexParams = tc.stored
			def.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}

			field := &schemapb.FieldSchema{
				Name: "vec", FieldID: s.fieldID, DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			}
			handler := meta.NewNMockHandler(s.T())
			handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
				ID: s.collID, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}},
			}, nil)
			cm := mocks.NewChunkManager(s.T())
			cm.EXPECT().RootPath().Return("root")

			it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: s.segID, CollectionID: s.collID, PartitionID: s.partID, NumOfRows: 1024,
			}}
			req, err := it.prepareJobRequest(context.Background(), segment, segIndex, im.GetIndexParams(s.collID, s.indexID), "DISKANN")
			s.Require().NoError(err)
			val, err := GetIndexParam(req.GetIndexParams(), indexparams.SearchCacheBudgetRatioKey)
			s.Require().NoError(err)
			s.Equal(tc.want, val)
		})
	}
}

func TestPrepareJobRequestArrayOfVectorDiskANNEndToEndAfterMetacacheNormalization(t *testing.T) {
	const (
		collID    = int64(10)
		partID    = int64(20)
		segID     = int64(300)
		fieldID   = int64(103)
		indexID   = int64(400)
		buildID   = int64(500)
		groupSize = int64(512 << 20)
	)
	manifest := packed.MarshalManifestPath("files/insert_log/10/20/300", 1)
	vecArrayField := &schemapb.FieldSchema{
		FieldID:     fieldID,
		Name:        "clips[clip_embedding1]",
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
		TypeParams:  []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
	}
	schema := &schemapb.CollectionSchema{
		Name:   "struct_diskann_e2e",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 102,
			Name:    "clips",
			Fields:  []*schemapb.FieldSchema{vecArrayField},
		}},
	}

	// Publish through real metacache.PutSegment with Binlogs + complete V3 Stats,
	// confirming real normalization clears Binlogs before index job dispatch.
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{ID: collID, Schema: schema, Partitions: []int64{partID}})
	ms.PutSegment(&datapb.SegmentInfo{
		ID:             segID,
		CollectionID:   collID,
		PartitionID:    partID,
		InsertChannel:  "ch1",
		NumOfRows:      3000,
		MaxRowNum:      3000,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L2,
		IsSorted:       true,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID:     fieldID,
			ChildFields: []int64{fieldID},
			Format:      "parquet",
			Binlogs:     []*datapb.Binlog{{LogID: 1, EntriesNum: 3000, MemorySize: groupSize}},
		}},
		Stats: &datapb.Statistics{
			InsertBinlogCount:  1,
			InsertBinlogSize:   groupSize,
			Formats:            []string{"parquet"},
			ValidElementCounts: map[int64]int64{fieldID: 9000},
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{{
					GroupId:    fieldID,
					FieldIds:   []int64{fieldID},
					MemorySize: groupSize,
				}},
			},
		},
	})
	cached, ok := ms.GetSegment(segID)
	require.True(t, ok)
	require.Empty(t, cached.GetBinlogs(), "real metacache normalization must clear V3 Binlogs")

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()
	mt := &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)}
	im := createIndexMetaWithSegment(catalog, collID, partID, segID, indexID, fieldID, buildID)
	mt.IndexCatalog = im
	im.Indexes[collID][indexID].IndexParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "DISKANN"},
		{Key: common.MetricTypeKey, Value: "MAX_SIM_COSINE"},
	}
	segIndex, ok := im.SegmentBuildInfo.Get(buildID)
	require.True(t, ok)
	segIndex.NumRows = 3000

	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, collID).Return(&meta.CollectionInfo{
		ID: collID, Schema: schema, Partitions: []int64{partID},
	}, nil).Maybe()
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("root").Maybe()

	it := NewIndexBuildTask(segIndex, 1, mt, im, handler, cm, NewIndexEngineVersionManager())
	req, err := it.prepareJobRequest(context.Background(), meta.NewSegmentInfo(cached), segIndex, im.Indexes[collID][indexID].IndexParams, "DISKANN")
	require.NoError(t, err)
	require.Equal(t, groupSize, req.GetReadBasisBytes())
	require.Equal(t, groupSize, req.GetFieldSize())
	require.Len(t, req.GetInsertLogs(), 1)
	require.Equal(t, fieldID, req.GetInsertLogs()[0].GetFieldID())
	require.Equal(t, groupSize, req.GetInsertLogs()[0].GetBinlogs()[0].GetMemorySize())

	// An old DataNode reads InsertLogs and a new one reads ReadBasisBytes. Both
	// must derive the same positive DISKANN budgets.
	for _, tc := range []struct {
		name string
		size int64
	}{
		{"old-datanode-insert-logs", req.GetInsertLogs()[0].GetBinlogs()[0].GetMemorySize()},
		{"new-datanode-read-basis", req.GetReadBasisBytes()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := map[string]string{
				indexparams.PQCodeBudgetRatioKey:      "0.125",
				indexparams.NumBuildThreadRatioKey:    "1.0",
				indexparams.SearchCacheBudgetRatioKey: "0.10",
			}
			require.NoError(t, indexparams.SetDiskIndexBuildParams(params, tc.size))
			require.Equal(t, "0.062500", params[indexparams.PQCodeBudgetKey])
			require.Equal(t, "0.050000", params[indexparams.SearchCacheBudgetKey])
		})
	}
}
