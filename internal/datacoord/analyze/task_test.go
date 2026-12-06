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

package analyze

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type analyzeTaskSuite struct {
	suite.Suite
	mt *meta.Meta
	am *AnalyzeMeta

	collID  int64
	partID  int64
	fieldID int64
	taskID  int64
}

func Test_analyzeTaskSuite(t *testing.T) {
	suite.Run(t, new(analyzeTaskSuite))
}

func (s *analyzeTaskSuite) SetupTest() {
	s.collID = 1
	s.partID = 2
	s.fieldID = 3
	s.taskID = 1000

	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	analyzeMt := &AnalyzeMeta{
		Ctx:     context.Background(),
		Catalog: catalog,
		Tasks:   make(map[int64]*indexpb.AnalyzeTask),
	}

	analyzeTask := &indexpb.AnalyzeTask{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		FieldID:      s.fieldID,
		FieldName:    "vector_field",
		Mode:         clusteringpb.AnalyzeMode_VectorClusterTrain,
		NumClusters:  2,
		MetricType:   "L2",
		FieldType:    schemapb.DataType_FloatVector,
		TaskID:       s.taskID,
		Version:      1,
		SegmentIDs:   []int64{101, 102},
		NodeID:       0,
		State:        indexpb.JobState_JobStateInit,
		FailReason:   "",
		Dim:          128,
	}
	analyzeMt.Tasks[s.taskID] = analyzeTask

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  s.fieldID,
				Name:     "vector_field",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		},
	}

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{ID: s.collID, Schema: schema})

	segments := meta.NewSegmentsInfo(ms)
	segments.SetSegment(101, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           101,
			CollectionID: s.collID,
			PartitionID:  s.partID,
			State:        commonpb.SegmentState_Flushed,
			NumOfRows:    1000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: s.fieldID, Binlogs: []*datapb.Binlog{{LogID: 1001}, {LogID: 1002}}},
			},
		},
	})
	segments.SetSegment(102, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           102,
			CollectionID: s.collID,
			PartitionID:  s.partID,
			State:        commonpb.SegmentState_Flushed,
			NumOfRows:    2000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: s.fieldID, Binlogs: []*datapb.Binlog{{LogID: 2001}, {LogID: 2002}}},
			},
		},
	})

	s.mt = &meta.Meta{
		Segments:  segments,
		MetaStore: ms,
	}
	s.am = analyzeMt
}

func (s *analyzeTaskSuite) TestBasicTaskOperations() {
	at := NewAnalyzeTask(s.am.GetTask(s.taskID), s.mt, s.am)

	s.Run("task type and state", func() {
		s.Equal(taskcommon.Analyze, at.GetTaskType())
		s.Equal(at.GetState(), at.GetTaskState())
		s.Equal(Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64(), at.GetTaskSlot())
	})

	s.Run("time management", func() {
		now := time.Now()

		at.SetTaskTime(taskcommon.TimeQueue, now)
		s.Equal(now, at.GetTaskTime(taskcommon.TimeQueue))

		at.SetTaskTime(taskcommon.TimeStart, now)
		s.Equal(now, at.GetTaskTime(taskcommon.TimeStart))

		at.SetTaskTime(taskcommon.TimeEnd, now)
		s.Equal(now, at.GetTaskTime(taskcommon.TimeEnd))
	})

	s.Run("state management", func() {
		at.SetState(indexpb.JobState_JobStateInProgress, "test reason")
		s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
		s.Equal("test reason", at.GetFailReason())
	})
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker() {
	at := NewAnalyzeTask(s.am.GetTask(s.taskID), s.mt, s.am)

	s.Run("task not exist in meta", func() {
		originalTask := s.am.Tasks[s.taskID]
		delete(s.am.Tasks, s.taskID)
		at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateNone, at.GetState())
		s.am.Tasks[s.taskID] = originalTask
	})

	s.Run("successful creation", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateAnalyze(mock.Anything, mock.MatchedBy(func(req *workerpb.AnalyzeRequest) bool {
			return req.GetMode() == clusteringpb.AnalyzeMode_VectorClusterTrain &&
				req.GetNumClusters() == 2 &&
				req.GetMetricType() == "L2" &&
				len(req.GetSegmentStats()) == 2
		}), mock.Anything).Return(nil)

		catalog := catalogmocks.NewDataCoordCatalog(s.T())
		catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
		s.am.Catalog = catalog

		at.CreateTaskOnWorker(1, cluster, at.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
	})
}

func (s *analyzeTaskSuite) TestAnalyzeDispatchRejectsMissingSegment() {
	old := s.am.GetTask(s.taskID)
	task := proto.Clone(old).(*indexpb.AnalyzeTask)
	task.SegmentIDs = []int64{9999}
	s.am.Tasks[s.taskID] = task
	defer func() { s.am.Tasks[s.taskID] = old }()
	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Once()
	s.am.Catalog = catalog
	at := NewAnalyzeTask(task, s.mt, s.am)
	at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateFailed, at.GetState())
}

func (s *analyzeTaskSuite) TestQueryTaskOnWorker() {
	task := s.am.GetTask(s.taskID)
	task.NodeID, task.State = 1, indexpb.JobState_JobStateInProgress
	at := NewAnalyzeTask(task, s.mt, s.am)
	cluster := session.NewMockCluster(s.T())
	result := &workerpb.AnalyzeResult{TaskID: task.TaskID, Version: task.Version, State: indexpb.JobState_JobStateFinished, CentroidsFile: "files/analyze_stats/1000/1/1/2/3/centroids"}
	cluster.EXPECT().QueryAnalyze(task.NodeID, mock.Anything).Return(&workerpb.AnalyzeResults{Results: []*workerpb.AnalyzeResult{result}}, nil)
	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog
	at.QueryTaskOnWorker(cluster)
	s.Equal(result.State, at.State)
	s.Equal(result.CentroidsFile, s.am.GetTask(s.taskID).CentroidsFile)
}

func (s *analyzeTaskSuite) TestDropTaskOnWorker() {
	at := NewAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID: s.taskID,
		NodeID: 1,
		State:  indexpb.JobState_JobStateInProgress,
	}, s.mt, s.am)

	s.Run("drop failed", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropAnalyze(mock.Anything, mock.Anything).Return(fmt.Errorf("mock error"))
		at.DropTaskOnWorker(cluster)
	})

	s.Run("drop success", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropAnalyze(mock.Anything, mock.Anything).Return(nil)
		at.DropTaskOnWorker(cluster)
	})
}

func (s *analyzeTaskSuite) TestExplicitAnalyzeRecoversAfterWorkerLeaves() {
	for _, mode := range []clusteringpb.AnalyzeMode{
		clusteringpb.AnalyzeMode_VectorClusterTrain,
		clusteringpb.AnalyzeMode_VectorClusterRefresh,
		clusteringpb.AnalyzeMode_VectorClusterScore,
	} {
		s.Run(mode.String(), func() {
			task := &indexpb.AnalyzeTask{
				TaskID:       888,
				CollectionID: s.collID,
				PartitionID:  s.partID,
				FieldID:      s.fieldID,
				FieldType:    schemapb.DataType_FloatVector,
				Dim:          128,
				NumClusters:  2,
				MetricType:   "L2",
				SegmentIDs:   []int64{101},
				NodeID:       81,
				Version:      4,
				State:        indexpb.JobState_JobStateInProgress,
				Mode:         mode,
			}
			catalog := catalogmocks.NewDataCoordCatalog(s.T())
			worker := session.NewMockCluster(s.T())
			m := &AnalyzeMeta{Ctx: context.Background(), Catalog: catalog, Tasks: map[int64]*indexpb.AnalyzeTask{task.TaskID: task}}
			catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil)
			switch mode {
			case clusteringpb.AnalyzeMode_VectorClusterTrain:
				worker.EXPECT().QueryAnalyze(int64(81), mock.Anything).Return(nil, merr.ErrNodeNotFound).Once()
				worker.EXPECT().DropAnalyze(int64(81), task.TaskID).Return(merr.ErrNodeNotFound).Once()
				worker.EXPECT().CreateAnalyze(int64(82), mock.MatchedBy(func(r *workerpb.AnalyzeRequest) bool {
					return r.GetVersion() == 5 && r.GetMode() == mode && len(r.GetSegmentStats()) == 1
				}), mock.Anything).Return(nil).Once()
			case clusteringpb.AnalyzeMode_VectorClusterRefresh:
				worker.EXPECT().QueryVectorClusterRefresh(int64(81), task.TaskID).Return(nil, merr.ErrNodeNotFound).Once()
				worker.EXPECT().DropVectorClusterRefresh(int64(81), task.TaskID).Return(merr.ErrNodeNotFound).Once()
				worker.EXPECT().CreateVectorClusterRefresh(int64(82), mock.MatchedBy(func(r *workerpb.VectorClusterRefreshRequest) bool {
					return r.GetVersion() == 5 && len(r.GetVectorSegments()) == 1
				}), s.collID, mock.Anything).Return(nil).Once()
			case clusteringpb.AnalyzeMode_VectorClusterScore:
				worker.EXPECT().QueryVectorClusterScore(int64(81), task.TaskID).Return(nil, merr.ErrNodeNotFound).Once()
				worker.EXPECT().DropVectorClusterScore(int64(81), task.TaskID).Return(merr.ErrNodeNotFound).Once()
				worker.EXPECT().CreateVectorClusterScore(int64(82), mock.MatchedBy(func(r *workerpb.VectorClusterScoreRequest) bool {
					return r.GetVersion() == 5 && len(r.GetVectorSegments()) == 1 && r.GetSegmentNumRows()[101] == 1000
				}), s.collID, mock.Anything).Return(nil).Once()
			}

			at := NewAnalyzeTask(task, s.mt, m)
			at.QueryTaskOnWorker(worker)

			s.Require().Equal(indexpb.JobState_JobStateInit, at.GetState())
			s.Equal(task.GetVersion(), at.GetVersion())
			at.CreateTaskOnWorker(82, worker, taskcommon.Resource{Memory: 65536})
			s.Equal(int64(5), m.GetTask(task.TaskID).GetVersion())
			s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
		})
	}
}

func (s *analyzeTaskSuite) TestCleanupReadsUnacknowledgedAnalyzeRegistration() {
	ctx := context.Background()
	scope := &clusteringpb.ClusterScope{CollectionId: 2, PartitionId: 3, FieldId: 4, Channel: "ch"}
	task := &indexpb.AnalyzeTask{TaskID: 12, CollectionID: 2, PartitionID: 3, FieldID: 4, Mode: clusteringpb.AnalyzeMode_VectorClusterTrain, State: indexpb.JobState_JobStateInit}
	catalog := catalogmocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().Get(mock.Anything, metastore.AnalyzeTaskType, []string{"12"}).Return(task, metastore.Revision(1), nil).Once()
	m := &AnalyzeMeta{Ctx: ctx, Catalog: catalog, Tasks: make(map[int64]*indexpb.AnalyzeTask)}
	otherScope := &clusteringpb.ClusterScope{CollectionId: 2, PartitionId: 3, FieldId: 5, Channel: "ch"}
	s.Error(m.AbortClusterTask(ctx, 12, task.Mode, otherScope, func(int64) { s.FailNow("a mismatched owner aborted the worker") }))
	aborted := false
	catalog.EXPECT().Update(mock.Anything, mock.MatchedBy(func(a metastore.UpdateAction) bool {
		t, ok := a.Entry.(*indexpb.AnalyzeTask)
		return ok && a.Type == metastore.ActionUpdate && aborted && t.GetState() == indexpb.JobState_JobStateFailed
	})).Return(nil).Once()
	catalog.EXPECT().Update(mock.Anything, mock.MatchedBy(func(a metastore.UpdateAction) bool { return a.Type == metastore.ActionDelete })).Return(nil).Once()
	s.Require().NoError(m.AbortClusterTask(ctx, 12, task.Mode, scope, func(id int64) { s.Equal(int64(12), id); aborted = true }))
	s.Nil(m.GetTask(12))
}
