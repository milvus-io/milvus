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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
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

func (s *analyzeTaskSuite) SetupSuite() {
	s.collID = 1
	s.partID = 2
	s.fieldID = 3
	s.taskID = 1000

	// Mock analyze meta
	catalog := catalogmocks.NewGenericCatalog(s.T())
	analyzeMt := &AnalyzeMeta{
		Ctx:     context.Background(),
		Catalog: catalog,
		Tasks:   make(map[int64]*indexpb.AnalyzeTask),
	}

	// Add task to analyze meta
	analyzeTask := &indexpb.AnalyzeTask{
		CollectionID: s.collID,
		PartitionID:  s.partID,
		FieldID:      s.fieldID,
		FieldName:    "vector_field",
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
	at := NewAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID: s.taskID,
		State:  indexpb.JobState_JobStateInit,
	}, s.mt, s.am)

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
	at := NewAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID: s.taskID,
		State:  indexpb.JobState_JobStateInit,
	}, s.mt, s.am)

	s.Run("task not exist in meta", func() {
		// Remove task from meta
		originalTask := s.am.Tasks[s.taskID]
		delete(s.am.Tasks, s.taskID)
		at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateNone, at.GetState())

		// Restore task
		s.am.Tasks[s.taskID] = originalTask
	})

	s.Run("successful creation", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateAnalyze(mock.Anything, mock.Anything, mock.Anything).Return(nil)

		// Mock the UpdateVersion function
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
		s.am.Catalog = catalog

		at.CreateTaskOnWorker(1, cluster, at.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
	})
}

func (s *analyzeTaskSuite) newTask() *analyzeTask {
	return NewAnalyzeTask(&indexpb.AnalyzeTask{
		CollectionID: s.collID,
		TaskID:       s.taskID,
		State:        indexpb.JobState_JobStateInit,
	}, s.mt, s.am)
}

// restoreMetaTask puts back the task the suite was set up with, so a test that
// persists a state transition does not leak it into the following tests.
func (s *analyzeTaskSuite) restoreMetaTask(task *indexpb.AnalyzeTask) {
	s.am.Tasks[s.taskID] = task
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_SegmentNil() {
	// Replace segment 102 with a dropped segment so it's filtered out by isSegmentHealthy
	s.mt.Segments.SetSegment(102, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:    102,
			State: commonpb.SegmentState_Dropped,
		},
	})
	defer func() {
		s.mt.Segments.SetSegment(102, &meta.SegmentInfo{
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
	}()

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog
	defer s.restoreMetaTask(s.am.Tasks[s.taskID])

	at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateFailed, at.GetState())
	s.Contains(at.GetFailReason(), "102")
	// The terminal state must be persisted, not only set on the scheduler-owned copy.
	s.Equal(indexpb.JobState_JobStateFailed, s.am.GetTask(s.taskID).GetState())
	s.Contains(s.am.GetTask(s.taskID).GetFailReason(), "102")
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_DimExtractionError() {
	// Use a schema with missing dim TypeParams
	badSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:    s.fieldID,
				Name:       "vector_field",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{}, // no dim
			},
		},
	}
	origColl := s.mt.GetCollection(s.collID)
	s.mt.AddCollection(&meta.CollectionInfo{ID: s.collID, Schema: badSchema})
	defer func() {
		if origColl != nil {
			s.mt.AddCollection(origColl)
		} else {
			s.mt.DropCollection(s.collID)
		}
	}()

	// Must create task AFTER swapping collections so schema is the bad one
	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog

	at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
	// Should reset to Init state on dim error
	s.Equal(indexpb.JobState_JobStateInit, at.GetState())
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_DataTooSmall() {
	// Set MinCentroidsNum very high so data is considered too small
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("999999999")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog
	defer s.restoreMetaTask(s.am.Tasks[s.taskID])

	at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
	// data too small → skip → mark as finished
	s.Equal(indexpb.JobState_JobStateFinished, at.GetState())
	// Persisting Finished is what lets the GC recycle the task's analyze stats files.
	s.Equal(indexpb.JobState_JobStateFinished, s.am.GetTask(s.taskID).GetState())
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_TerminalStateNotPersisted() {
	// Set MinCentroidsNum very high so data is considered too small
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("999999999")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	// The first save is UpdateVersion, the second one is the terminal state transition.
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil).Once()
	catalog.On("Update", mock.Anything, mock.Anything).
		Return(merr.WrapErrServiceInternalMsg("mock save error")).Once()
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog
	defer s.restoreMetaTask(s.am.Tasks[s.taskID])
	stateBefore := s.am.GetTask(s.taskID).GetState()

	at.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), at.GetTaskResource())
	// A failed persistence leaves the task at Init so the scheduler re-enqueues it,
	// rather than dropping it on an in-memory-only terminal state.
	s.Equal(indexpb.JobState_JobStateInit, at.GetState())
	s.Equal(stateBefore, s.am.GetTask(s.taskID).GetState())
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_NumClustersCapped() {
	// Set MaxCentroidsNum=1, MinCentroidsNum=1, SegmentMaxSize very small to force numClusters > max
	origMax := Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.SwapTempValue("1")
	defer Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.SwapTempValue(origMax)
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)
	origSegSize := Params.DataCoordCfg.SegmentMaxSize.SwapTempValue("0.0001")
	defer Params.DataCoordCfg.SegmentMaxSize.SwapTempValue(origSegSize)

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog

	charged := taskcommon.Resource{CPU: 3, Memory: 123 << 20}
	var placed taskcommon.Resource
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreateAnalyze(mock.Anything, mock.MatchedBy(func(req *workerpb.AnalyzeRequest) bool {
		return req.NumClusters == 1 // capped at MaxCentroidsNum=1
	}), mock.Anything).RunAndReturn(
		func(_ int64, _ *workerpb.AnalyzeRequest, resource taskcommon.Resource) error {
			placed = resource
			return nil
		})

	at.CreateTaskOnWorker(1, cluster, charged)
	s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
	// The dispatch ships exactly what the scheduler placed the task on.
	s.Equal(charged, placed)
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_CreateAnalyzeError() {
	// Ensure numClusters passes the min check
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreateAnalyze(mock.Anything, mock.Anything, mock.Anything).Return(fmt.Errorf("node down"))
	cluster.EXPECT().DropAnalyze(mock.Anything, mock.Anything).Return(nil)

	at.CreateTaskOnWorker(1, cluster, at.GetTaskResource())
	// Should NOT be InProgress since CreateAnalyze failed
	s.NotEqual(indexpb.JobState_JobStateInProgress, at.GetState())
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_SegmentStatsPopulated() {
	// Ensure numClusters passes the min check
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreateAnalyze(mock.Anything, mock.MatchedBy(func(req *workerpb.AnalyzeRequest) bool {
		// Verify SegmentStats are populated correctly
		if len(req.SegmentStats) != 2 {
			return false
		}
		stat101 := req.SegmentStats[101]
		stat102 := req.SegmentStats[102]
		if stat101 == nil || stat102 == nil {
			return false
		}
		// segment 101: 1000 rows, binlogs [1001, 1002]
		if stat101.NumRows != 1000 || len(stat101.LogIDs) != 2 {
			return false
		}
		// segment 102: 2000 rows, binlogs [2001, 2002]
		if stat102.NumRows != 2000 || len(stat102.LogIDs) != 2 {
			return false
		}
		// Dim should be 128
		if req.Dim != 128 {
			return false
		}
		// Clustering params should be populated
		if req.MaxTrainSizeRatio == 0 || req.MaxClusterSize == 0 || req.TaskSlot == 0 {
			return false
		}
		return true
	}), mock.Anything).Return(nil)

	at.CreateTaskOnWorker(1, cluster, at.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_ManifestPropagated() {
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)

	// Segment 101 becomes a recovered StorageV3 segment: manifest set, no binlogs.
	s.mt.Segments.SetSegment(101, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             101,
			CollectionID:   s.collID,
			PartitionID:    s.partID,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      1000,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "{\"base_path\":\"root/segments/101\",\"ver\":3}",
			Binlogs:        nil,
		},
	})
	defer s.mt.Segments.SetSegment(101, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: 101, CollectionID: s.collID, PartitionID: s.partID,
			State: commonpb.SegmentState_Flushed, NumOfRows: 1000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: s.fieldID, Binlogs: []*datapb.Binlog{{LogID: 1001}, {LogID: 1002}}},
			},
		},
	})

	at := s.newTask()
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)
	s.am.Catalog = catalog

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().CreateAnalyze(mock.Anything, mock.MatchedBy(func(req *workerpb.AnalyzeRequest) bool {
		stat101 := req.SegmentStats[101]
		stat102 := req.SegmentStats[102]
		if stat101 == nil || stat102 == nil {
			return false
		}
		// V3: manifest set, logIDs empty.
		if stat101.ManifestPath == "" || len(stat101.LogIDs) != 0 {
			return false
		}
		// V1: manifest empty, logIDs present.
		if stat102.ManifestPath != "" || len(stat102.LogIDs) != 2 {
			return false
		}
		return true
	}), mock.Anything).Return(nil)

	at.CreateTaskOnWorker(1, cluster, at.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
}

func (s *analyzeTaskSuite) TestQueryTaskOnWorker() {
	at := NewAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID: s.taskID,
		NodeID: 1,
		State:  indexpb.JobState_JobStateInProgress,
	}, s.mt, s.am)

	s.Run("query failed", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryAnalyze(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error"))
		cluster.EXPECT().DropAnalyze(mock.Anything, mock.Anything).Return(nil)

		at.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, at.GetState())
	})

	s.Run("node not found", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryAnalyze(mock.Anything, mock.Anything).Return(nil, merr.ErrNodeNotFound)
		cluster.EXPECT().DropAnalyze(mock.Anything, mock.Anything).Return(nil)

		at.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, at.GetState())
	})

	s.Run("task finished", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryAnalyze(mock.Anything, mock.Anything).Return(&workerpb.AnalyzeResults{
			Results: []*workerpb.AnalyzeResult{{
				TaskID:     s.taskID,
				State:      indexpb.JobState_JobStateFinished,
				FailReason: "",
			}},
		}, nil)

		// Mock the FinishTask function
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil)
		s.am.Catalog = catalog

		at.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateFinished, at.GetState())
	})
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

		// This should just log the error and return
		at.DropTaskOnWorker(cluster)
	})

	s.Run("drop success", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropAnalyze(mock.Anything, mock.Anything).Return(nil)

		// This should complete successfully
		at.DropTaskOnWorker(cluster)
	})
}

func (s *analyzeTaskSuite) TestClusterStatsInitPricingThresholdAndAttemptRotation() {
	origSegMax := Params.DataCoordCfg.SegmentMaxSize.SwapTempValue("1")
	defer Params.DataCoordCfg.SegmentMaxSize.SwapTempValue(origSegMax)
	origMult := Params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.SwapTempValue("10")
	defer Params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.SwapTempValue(origMult)

	scope := &clusteringpb.ClusterScope{
		CollectionId: s.collID,
		PartitionId:  s.partID,
		Channel:      "ch0",
		FieldId:      s.fieldID,
	}
	initPath := metautil.BuildClusterStatsSnapshotAttemptPath("files", s.collID, s.partID, "ch0", s.fieldID, 888, 1, "att0")
	clusterInitTask := &indexpb.AnalyzeTask{
		TaskID:              888,
		CollectionID:        s.collID,
		PartitionID:         s.partID,
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{101, 102},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: initPath},
		ClusterGroupIdBegin: 889,
		IsManual:            true, // manual trigger MUST NOT bypass 10 * max_segment_size!
	}

	// 1. Verify 10% trainSampleRatio pricing on target column (vs 100% legacy Analyze pricing).
	at := NewAnalyzeTask(clusterInitTask, s.mt, s.am)
	legacyAt := NewAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID:       887,
		CollectionID: s.collID,
		PartitionID:  s.partID,
		FieldID:      s.fieldID,
		FieldType:    schemapb.DataType_FloatVector,
		SegmentIDs:   []int64{101, 102},
	}, s.mt, s.am)
	fullFieldBytes := int64(3000 * 128 * 4)
	s.Equal(taskresource.ClusterStatsInit(fullFieldBytes, 0.10), at.GetTaskResource())
	s.Equal(taskresource.Analyze(fullFieldBytes), legacyAt.GetTaskResource())

	// 2. Admission threshold is computed via initDataSizeMultiplierLimit (10 * 1 MiB = 10 MiB);
	// once admitted, dispatch does NOT re-check byte threshold and only retires without snapshot when no live sorted L1 rows remain.
	s.Equal(int64(10<<20), RequiredClusterInitBytes(1<<20))
	emptyPartTask := &indexpb.AnalyzeTask{
		TaskID:              888,
		CollectionID:        s.collID,
		PartitionID:         999999, // partition has zero eligible sorted L1 segments
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{},
		State:               indexpb.JobState_JobStateInit,
		Scope:               &clusteringpb.ClusterScope{CollectionId: s.collID, PartitionId: 999999, Channel: "ch0", FieldId: s.fieldID},
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: initPath},
		ClusterGroupIdBegin: 889,
		IsManual:            true,
	}
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil)
	am := &AnalyzeMeta{
		Ctx:     context.Background(),
		Catalog: catalog,
		Tasks:   map[int64]*indexpb.AnalyzeTask{888: emptyPartTask},
	}
	atEmpty := NewAnalyzeTask(emptyPartTask, s.mt, am)
	atEmpty.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), atEmpty.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateFinished, atEmpty.GetState())
	s.Nil(am.GetTask(888).GetPublishedSnapshot())

	// 3. With >= 10 * max_segment_size (12 MiB StorageV3 segment), dispatch rotates 7-level <analyze_version> attempt UUID
	// and populates V3 ManifestPath + 384 max_active_groups + 10% train_sample_ratio.
	s.mt.Segments.SetSegment(109, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             109,
		CollectionID:   s.collID,
		PartitionID:    s.partID,
		InsertChannel:  "ch0",
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       true,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   "files/insert_log/1/2/109/_metadata/manifest-1.avro",
		NumOfRows:      25000,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID:     0,
			ChildFields: []int64{s.fieldID},
			Binlogs:     []*datapb.Binlog{{LogID: 9001, LogSize: 12 << 20, MemorySize: 12 << 20}},
		}},
	}))
	defer s.mt.Segments.DropSegment(109)

	readyTask := &indexpb.AnalyzeTask{
		TaskID:              890,
		CollectionID:        s.collID,
		PartitionID:         s.partID,
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{109},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: metautil.BuildClusterStatsSnapshotAttemptPath("files", s.collID, s.partID, "ch0", s.fieldID, 890, 1, "att0")},
		ClusterGroupIdBegin: 891,
	}
	am.Tasks[890] = readyTask
	worker := session.NewMockCluster(s.T())
	var dispatchedPath string
	worker.EXPECT().CreateAnalyze(int64(81), mock.MatchedBy(func(r *workerpb.AnalyzeRequest) bool {
		analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(r.GetCandidateSnapshot())
		return ok &&
			analyzeVer == 890 &&
			r.GetCandidateSnapshot().GetPath() != readyTask.GetCandidateSnapshot().GetPath() &&
			r.GetMaxActiveGroups() == 384 &&
			r.GetTrainSampleRatio() == 0.10 &&
			r.GetSegmentStats()[109].GetManifestPath() == "files/insert_log/1/2/109/_metadata/manifest-1.avro" &&
			len(r.GetSegmentStats()[109].GetLogIDs()) == 0
	}), mock.Anything).Run(func(_ int64, r *workerpb.AnalyzeRequest, _ taskcommon.Resource) {
		dispatchedPath = r.GetCandidateSnapshot().GetPath()
	}).Return(nil).Once()

	atReady := NewAnalyzeTask(readyTask, s.mt, am)
	atReady.CreateTaskOnWorker(81, worker, atReady.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateInProgress, atReady.GetState())

	// 4. Worker leaves (ErrNodeNotFound) -> QueryTaskOnWorker resets to Init and next dispatch rotates attempt UUID again.
	worker.EXPECT().QueryAnalyze(int64(81), mock.Anything).Return(nil, merr.ErrNodeNotFound).Once()
	worker.EXPECT().DropAnalyze(int64(81), int64(890)).Return(merr.ErrNodeNotFound).Once()
	atReady.QueryTaskOnWorker(worker)
	s.Equal(indexpb.JobState_JobStateInit, atReady.GetState())

	worker.EXPECT().CreateAnalyze(int64(82), mock.MatchedBy(func(r *workerpb.AnalyzeRequest) bool {
		analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(r.GetCandidateSnapshot())
		return ok && analyzeVer == 890 && r.GetVersion() == 2 && r.GetCandidateSnapshot().GetPath() != dispatchedPath
	}), mock.Anything).Return(nil).Once()
	atReady.CreateTaskOnWorker(82, worker, atReady.GetTaskResource())
	s.Equal(indexpb.JobState_JobStateInProgress, atReady.GetState())
}

func (s *analyzeTaskSuite) TestAbortClusterTaskVerifiesScopeOwnership() {
	ctx := context.Background()
	scope := &clusteringpb.ClusterScope{CollectionId: 2, PartitionId: 3, FieldId: 4, Channel: "ch"}
	task := &indexpb.AnalyzeTask{
		TaskID:       12,
		CollectionID: 2,
		PartitionID:  3,
		FieldID:      4,
		Scope:        scope,
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   scope,
			Version: 1,
			Path:    metautil.BuildClusterStatsSnapshotAttemptPath("files", 2, 3, "ch", 4, 12, 1, "att12"),
		},
		State: indexpb.JobState_JobStateInit,
	}
	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.EXPECT().Get(mock.Anything, metastore.AnalyzeTaskType, []string{"12"}).Return(task, metastore.Revision(1), nil).Once()
	m := &AnalyzeMeta{Ctx: ctx, Catalog: catalog, Tasks: make(map[int64]*indexpb.AnalyzeTask)}
	otherScope := &clusteringpb.ClusterScope{CollectionId: 2, PartitionId: 3, FieldId: 5, Channel: "ch"}
	s.Error(m.AbortClusterTask(ctx, 12, otherScope, func(int64) { s.FailNow("mismatched owner must not abort") }))
	aborted := false
	catalog.EXPECT().Update(mock.Anything, mock.MatchedBy(func(a metastore.UpdateAction) bool {
		t, ok := a.Entry.(*indexpb.AnalyzeTask)
		return ok && a.Type == metastore.ActionUpdate && aborted && t.GetState() == indexpb.JobState_JobStateFailed
	})).Return(nil).Once()
	catalog.EXPECT().Update(mock.Anything, mock.MatchedBy(func(a metastore.UpdateAction) bool { return a.Type == metastore.ActionDelete })).Return(nil).Once()
	s.Require().NoError(m.AbortClusterTask(ctx, 12, scope, func(id int64) { s.Equal(int64(12), id); aborted = true }))
	s.Nil(m.GetTask(12))
}

func (s *analyzeTaskSuite) TestClusterStatsInitPricingMatchesDispatchedSegmentSet() {
	ctx := context.Background()
	origSegMax := Params.DataCoordCfg.SegmentMaxSize.SwapTempValue("1")
	defer Params.DataCoordCfg.SegmentMaxSize.SwapTempValue(origSegMax)
	origMult := Params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.SwapTempValue("10")
	defer Params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.SwapTempValue(origMult)

	memKV := meta.NewMetaMemoryKV()
	realCat := datacoordkv.NewCatalog(memKV, "")
	store := metacache.NewMetaStore(realCat)
	mt, err := meta.NewMeta(ctx, realCat, nil, store, nil, func(context.Context, []int64) (meta.SegmentIndexCatalog, meta.CompactionProtection, error) {
		return nil, nil, nil
	})
	s.Require().NoError(err)
	mt.DataViewManager = dataview.NewManager(realCat, nil)

	schema := s.mt.GetCollection(s.collID).Schema
	mt.AddCollection(&meta.CollectionInfo{
		ID:            s.collID,
		Schema:        schema,
		Properties:    []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "600"}},
		Partitions:    []int64{s.partID},
		VChannelNames: []string{"ch0"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: s.collID,
		VChannels:    []string{"ch0"},
	})
	s.Require().NoError(err)

	// Segment 109 (12 MiB) exists when GetTaskResource() prices the task.
	seg109 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            109,
		CollectionID:  s.collID,
		PartitionID:   s.partID,
		InsertChannel: "ch0",
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		State:         commonpb.SegmentState_Flushed,
		NumOfRows:     25000,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: s.fieldID,
			Binlogs: []*datapb.Binlog{{LogID: 9001, LogSize: 12 << 20, MemorySize: 12 << 20}},
		}},
	})
	s.Require().NoError(mt.AddSegment(ctx, seg109))
	_, err = mt.DataViewManager.RecomputeNow(ctx, s.collID, mt.LoadableProjection)
	s.Require().NoError(err)

	scope := &clusteringpb.ClusterScope{
		CollectionId: s.collID,
		PartitionId:  s.partID,
		Channel:      "ch0",
		FieldId:      s.fieldID,
	}
	am, err := NewAnalyzeMeta(ctx, realCat)
	s.Require().NoError(err)
	taskProto := &indexpb.AnalyzeTask{
		TaskID:              991,
		CollectionID:        s.collID,
		PartitionID:         s.partID,
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{109},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: metautil.BuildClusterStatsSnapshotAttemptPath("files", s.collID, s.partID, "ch0", s.fieldID, 991, 1, "att0")},
		ClusterGroupIdBegin: 992,
	}
	s.Require().NoError(am.AddAnalyzeTask(taskProto))

	at := NewAnalyzeTask(taskProto, mt, am)
	pricedRes := at.GetTaskResource()
	expectedSeg109FieldBytes := taskresource.EstimateFieldSize(seg109, schema, s.fieldID)
	s.Equal(taskresource.ClusterStatsInit(expectedSeg109FieldBytes, 0.10), pricedRes)

	// Flush a large 24 MiB segment 110 AFTER GetTaskResource() cached the memory reservation, BEFORE CreateTaskOnWorker runs!
	seg110 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            110,
		CollectionID:  s.collID,
		PartitionID:   s.partID,
		InsertChannel: "ch0",
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		State:         commonpb.SegmentState_Flushed,
		NumOfRows:     50000,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: s.fieldID,
			Binlogs: []*datapb.Binlog{{LogID: 9002, LogSize: 24 << 20, MemorySize: 24 << 20}},
		}},
	})
	s.Require().NoError(mt.AddSegment(ctx, seg110))
	_, err = mt.DataViewManager.RecomputeNow(ctx, s.collID, mt.LoadableProjection)
	s.Require().NoError(err)

	// Dispatched AnalyzeRequest includes live DataView segments ([109, 110]) without re-pricing deferral!
	worker := session.NewMockCluster(s.T())
	worker.EXPECT().CreateAnalyze(int64(91), mock.MatchedBy(func(r *workerpb.AnalyzeRequest) bool {
		_, has109 := r.GetSegmentStats()[109]
		_, has110 := r.GetSegmentStats()[110]
		return len(r.GetSegmentStats()) == 2 && has109 && has110 &&
			r.GetCollectionTtlSeconds() == 600 && len(r.GetSegments()) == 2
	}), pricedRes).Return(nil).Once()

	at.CreateTaskOnWorker(91, worker, pricedRes)
	s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())

	// Scalar ClusterStatsInit must also forward Deltalogs and CollectionTtlSeconds to DataNode.
	scalarSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	scalarCollID := int64(77)
	mt.AddCollection(&meta.CollectionInfo{
		ID:            scalarCollID,
		Schema:        scalarSchema,
		Properties:    []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "300"}},
		Partitions:    []int64{s.partID},
		VChannelNames: []string{"ch0"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: scalarCollID,
		VChannels:    []string{"ch0"},
	})
	s.Require().NoError(err)
	scalarSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            309,
		CollectionID:  scalarCollID,
		PartitionID:   s.partID,
		InsertChannel: "ch0",
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		State:         commonpb.SegmentState_Flushed,
		NumOfRows:     10000,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 9101, LogSize: 12 << 20, MemorySize: 12 << 20}},
		}},
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogID: 9102, EntriesNum: 50}},
		}},
	})
	s.Require().NoError(mt.AddSegment(ctx, scalarSeg))
	_, err = mt.DataViewManager.RecomputeNow(ctx, scalarCollID, mt.LoadableProjection)
	s.Require().NoError(err)

	scalarScope := &clusteringpb.ClusterScope{
		CollectionId: scalarCollID,
		PartitionId:  s.partID,
		Channel:      "ch0",
		FieldId:      101,
	}
	scalarTaskProto := &indexpb.AnalyzeTask{
		TaskID:              995,
		CollectionID:        scalarCollID,
		PartitionID:         s.partID,
		FieldID:             101,
		FieldName:           "ck",
		FieldType:           schemapb.DataType_Int64,
		SegmentIDs:          []int64{309},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scalarScope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scalarScope, Version: 1, Path: metautil.BuildClusterStatsSnapshotAttemptPath("files", scalarCollID, s.partID, "ch0", 101, 995, 1, "att0")},
		ClusterGroupIdBegin: 2001,
	}
	s.Require().NoError(am.AddAnalyzeTask(scalarTaskProto))
	atScalar := NewAnalyzeTask(scalarTaskProto, mt, am)
	scalarRes := atScalar.GetTaskResource()
	worker.EXPECT().CreateAnalyze(int64(92), mock.MatchedBy(func(r *workerpb.AnalyzeRequest) bool {
		return r.GetCollectionTtlSeconds() == 300 &&
			len(r.GetSegments()) == 1 &&
			r.GetSegments()[0].GetSegmentID() == 309 &&
			len(r.GetSegments()[0].GetDeltalogs()) == 1
	}), scalarRes).Return(nil).Once()
	atScalar.CreateTaskOnWorker(92, worker, scalarRes)
	s.Equal(indexpb.JobState_JobStateInProgress, atScalar.GetState())
}

func (s *analyzeTaskSuite) TestClusterStatsInitConfigurableTrainSizeLimitAndFailFastScheduling() {
	ctx := context.Background()
	origLimit := Params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue("4096")
	defer Params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue(origLimit)
	origSample := Params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.SwapTempValue("0.10")
	defer Params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.SwapTempValue(origSample)
	origFactor := Params.DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue("2")
	defer Params.DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue(origFactor)
	origSchedInterval := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
	defer Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(origSchedInterval)

	// 1. Verify min(clusterTrainSizeLimit, fieldBytes * 10%) formula and effective proportional ratio.
	const giB = int64(1) << 30
	s.Equal(int64(2)*giB, taskresource.ClusterStatsInitSampleBytes(20*giB, 0, 0), "10% (2 GiB) < 4096 MB (4 GiB)")
	s.Equal(int64(4)*giB, taskresource.ClusterStatsInitSampleBytes(200*giB, 0, 0), "10% (20 GiB) capped by fixed 4096 MB (4 GiB)")
	s.InDelta(0.02, taskresource.ClusterStatsInitEffectiveSampleRatio(200*giB, 0, 0), 1e-9)
	Params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue("2048")
	s.Equal(int64(2)*giB, taskresource.ClusterStatsInitSampleBytes(200*giB, 0, 0), "configurable 2048 MB cap (2 GiB)")
	s.Equal(int64(4)*giB, taskresource.ClusterStatsInit(200*giB, 0).Memory, "2 GiB * factor(2) = 4 GiB")
	Params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue("4096")

	// Prepare large segment (80 GiB vector column -> 10% = 8 GiB capped at 4 GiB sampled -> 8 GiB required memory, effective ratio = 5%).
	s.mt.Segments.SetSegment(209, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            209,
		CollectionID:  s.collID,
		PartitionID:   s.partID,
		InsertChannel: "ch0",
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		State:         commonpb.SegmentState_Flushed,
		NumOfRows:     167772160, // 160M * 128 * 4B = 80 GiB
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: s.fieldID,
			Binlogs: []*datapb.Binlog{{LogID: 9901, LogSize: 80 * giB, MemorySize: 80 * giB}},
		}},
	}))
	defer s.mt.Segments.DropSegment(209)

	scope := &clusteringpb.ClusterScope{
		CollectionId: s.collID,
		PartitionId:  s.partID,
		Channel:      "ch0",
		FieldId:      s.fieldID,
	}

	// 2. Standard GlobalScheduler scheduling (aligned with ordinary AnalyzeTask):
	// When an idle worker has < 8 GiB available memory, GlobalScheduler schedules onto the idle worker
	// without pre-failing or down-sampling TrainSampleRatio by node memory size (4 GiB / 80 GiB = 0.05).
	memKV := meta.NewMetaMemoryKV()
	realCat := datacoordkv.NewCatalog(memKV, "")
	am, err := NewAnalyzeMeta(ctx, realCat)
	s.Require().NoError(err)

	overcommitProto := &indexpb.AnalyzeTask{
		TaskID:              1001,
		CollectionID:        s.collID,
		PartitionID:         s.partID,
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{209},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: metautil.BuildClusterStatsSnapshotAttemptPath("files", s.collID, s.partID, "ch0", s.fieldID, 1001, 1, "att0")},
		ClusterGroupIdBegin: 1002,
	}
	s.Require().NoError(am.AddAnalyzeTask(overcommitProto))
	atOvercommit := NewAnalyzeTask(overcommitProto, s.mt, am)

	var idleDispatchedRatio float64
	tightCluster := session.NewMockCluster(s.T())
	tightCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {
			NodeID:          1,
			AvailableSlots:  16,
			TotalCPU:        8,
			AvailableCPU:    8,
			TotalMemory:     16 * giB,
			AvailableMemory: 4 * giB,
			Idle:            true,
		},
	}).Maybe()
	tightCluster.EXPECT().CreateAnalyze(int64(1), mock.Anything, mock.Anything).RunAndReturn(
		func(_ int64, r *workerpb.AnalyzeRequest, _ taskcommon.Resource) error {
			idleDispatchedRatio = r.GetTrainSampleRatio()
			return nil
		}).Once()
	tightCluster.EXPECT().QueryAnalyze(int64(1), mock.Anything).Return(&workerpb.AnalyzeResults{
		Results: []*workerpb.AnalyzeResult{{TaskID: 1001, Version: 1, State: indexpb.JobState_JobStateInProgress}},
	}, nil).Maybe()

	sched := globalTask.NewGlobalTaskScheduler(ctx, tightCluster)
	sched.Start()
	sched.Enqueue(atOvercommit)
	s.Eventually(func() bool {
		t := am.GetTask(1001)
		return t != nil && t.GetState() == indexpb.JobState_JobStateInProgress
	}, 3*time.Second, 15*time.Millisecond)
	sched.Stop()
	s.InDelta(0.05, idleDispatchedRatio, 1e-9, "must dispatch fixed 4 GiB / 80 GiB = 0.05 sample ratio without shrinking to node size")

	// 3. With clusterTrainSizeLimit = 2048 MB (2 GiB sampled -> 4 GiB required, effective sample ratio = 2/80 = 0.025),
	// task fits on a worker with 5 GiB available memory and dispatches the proportional effective TrainSampleRatio.
	Params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue("2048")
	fitProto := &indexpb.AnalyzeTask{
		TaskID:              1005,
		CollectionID:        s.collID,
		PartitionID:         s.partID,
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{209},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: metautil.BuildClusterStatsSnapshotAttemptPath("files", s.collID, s.partID, "ch0", s.fieldID, 1005, 1, "att0")},
		ClusterGroupIdBegin: 1006,
	}
	s.Require().NoError(am.AddAnalyzeTask(fitProto))
	atFit := NewAnalyzeTask(fitProto, s.mt, am)

	fitCluster := session.NewMockCluster(s.T())
	fitCluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		2: {
			NodeID:          2,
			AvailableSlots:  16,
			TotalCPU:        8,
			AvailableCPU:    8,
			TotalMemory:     8 * giB,
			AvailableMemory: 5 * giB,
			Idle:            false,
		},
	}).Maybe()
	var dispatchedSampleRatio float64
	var dispatchedCharged taskcommon.Resource
	fitCluster.EXPECT().CreateAnalyze(int64(2), mock.Anything, mock.Anything).RunAndReturn(
		func(_ int64, r *workerpb.AnalyzeRequest, res taskcommon.Resource) error {
			dispatchedSampleRatio = r.GetTrainSampleRatio()
			dispatchedCharged = res
			return nil
		}).Once()
	fitCluster.EXPECT().QueryAnalyze(int64(2), mock.Anything).Return(&workerpb.AnalyzeResults{
		Results: []*workerpb.AnalyzeResult{{TaskID: 1005, Version: 1, State: indexpb.JobState_JobStateInProgress}},
	}, nil).Maybe()

	schedFit := globalTask.NewGlobalTaskScheduler(ctx, fitCluster)
	schedFit.Start()
	schedFit.Enqueue(atFit)
	s.Eventually(func() bool {
		t := am.GetTask(1005)
		return t != nil && t.GetState() == indexpb.JobState_JobStateInProgress
	}, 3*time.Second, 15*time.Millisecond)
	schedFit.Stop()
	s.InDelta(0.025, dispatchedSampleRatio, 1e-9)
	s.Equal(int64(4)*giB, dispatchedCharged.Memory)

	// 4. Worker-side CreateAnalyze error drops on worker and leaves task in JobStateInit for standard scheduler retry.
	rejProto := &indexpb.AnalyzeTask{
		TaskID:              1009,
		CollectionID:        s.collID,
		PartitionID:         s.partID,
		FieldID:             s.fieldID,
		FieldName:           "vector_field",
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 128,
		SegmentIDs:          []int64{209},
		State:               indexpb.JobState_JobStateInit,
		Scope:               scope,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: metautil.BuildClusterStatsSnapshotAttemptPath("files", s.collID, s.partID, "ch0", s.fieldID, 1009, 1, "att0")},
		ClusterGroupIdBegin: 1010,
	}
	s.Require().NoError(am.AddAnalyzeTask(rejProto))
	atRej := NewAnalyzeTask(rejProto, s.mt, am)
	rejWorker := session.NewMockCluster(s.T())
	rejWorker.EXPECT().CreateAnalyze(int64(3), mock.Anything, mock.Anything).
		Return(merr.WrapErrServiceMemoryLimitExceeded(float32(8*giB), float32(2*giB), "insufficient DataNode memory")).Once()
	rejWorker.EXPECT().DropAnalyze(int64(3), int64(1009)).Return(nil).Once()
	atRej.CreateTaskOnWorker(3, rejWorker, taskcommon.Resource{CPU: 1, Memory: 8 * giB})
	s.Equal(indexpb.JobState_JobStateInit, am.GetTask(1009).GetState())
}

type stubDiskIndexCatalog struct {
	meta.SegmentIndexCatalog
	allDisk bool
}

func (c stubDiskIndexCatalog) AllDenseWithDiskIndex(int64, *schemapb.CollectionSchema) bool {
	return c.allDisk
}

func (s *analyzeTaskSuite) TestCreateTaskOnWorker_WideTableDiskSegmentSizeAndMaxRows() {
	const giB = int64(1) << 30
	origSegSize := Params.DataCoordCfg.SegmentMaxSize.SwapTempValue("1024")
	defer Params.DataCoordCfg.SegmentMaxSize.SwapTempValue(origSegSize)
	origDiskSegSize := Params.DataCoordCfg.DiskSegmentMaxSize.SwapTempValue("2048")
	defer Params.DataCoordCfg.DiskSegmentMaxSize.SwapTempValue(origDiskSegSize)
	origMaxRatio := Params.DataCoordCfg.ClusteringCompactionMaxSegmentSizeRatio.SwapTempValue("1.0")
	defer Params.DataCoordCfg.ClusteringCompactionMaxSegmentSizeRatio.SwapTempValue(origMaxRatio)
	origMin := Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("16")
	defer Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue(origMin)
	origMax := Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.SwapTempValue("10240")
	defer Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.SwapTempValue(origMax)
	origMaxRows := Params.DataCoordCfg.SegmentMaxRows.SwapTempValue("4000000")
	defer Params.DataCoordCfg.SegmentMaxRows.SwapTempValue(origMaxRows)

	// Wide-table segment: only 2M rows (vector column 2M * 128 * 4B = ~1 GiB -> used to compute numClusters=1 < 16 and skip!),
	// while full segment size across scalar/JSON columns is 32 GiB.
	s.mt.Segments.SetSegment(301, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           301,
		CollectionID: s.collID,
		PartitionID:  s.partID,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    2_000_000,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: s.fieldID, Binlogs: []*datapb.Binlog{{LogID: 3101, LogSize: 1 * giB, MemorySize: 1 * giB}}},
			{FieldID: 999, Binlogs: []*datapb.Binlog{{LogID: 3102, LogSize: 31 * giB, MemorySize: 31 * giB}}},
		},
	}))
	defer s.mt.Segments.DropSegment(301)

	catalog := catalogmocks.NewGenericCatalog(s.T())
	catalog.On("Update", mock.Anything, mock.Anything).Return(nil)

	runLegacyDispatch := func(taskID int64, segID int64) int64 {
		tp := &indexpb.AnalyzeTask{
			TaskID:       taskID,
			CollectionID: s.collID,
			PartitionID:  s.partID,
			FieldID:      s.fieldID,
			FieldName:    "vector_field",
			FieldType:    schemapb.DataType_FloatVector,
			SegmentIDs:   []int64{segID},
			State:        indexpb.JobState_JobStateInit,
		}
		am := &AnalyzeMeta{
			Ctx:     context.Background(),
			Catalog: catalog,
			Tasks:   map[int64]*indexpb.AnalyzeTask{taskID: tp},
		}
		at := NewAnalyzeTask(tp, s.mt, am)
		var gotClusters int64
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateAnalyze(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, req *workerpb.AnalyzeRequest, _ taskcommon.Resource) error {
				gotClusters = req.GetNumClusters()
				return nil
			}).Once()
		at.CreateTaskOnWorker(1, cluster, taskcommon.Resource{CPU: 1, Memory: giB})
		s.Equal(indexpb.JobState_JobStateInProgress, at.GetState())
		return gotClusters
	}

	// 1. Wide table with default SegmentMaxSize=1024 MiB -> 32 GiB / 1 GiB = 32 clusters (not skipped!).
	s.Equal(int64(32), runLegacyDispatch(2001, 301))

	// 2. Wide table with AllDenseWithDiskIndex=true -> uses DiskSegmentMaxSize=2048 MiB -> 32 GiB / 2 GiB = 16 clusters.
	origIdxCat := s.mt.IndexCatalog
	s.mt.IndexCatalog = stubDiskIndexCatalog{allDisk: true}
	defer func() { s.mt.IndexCatalog = origIdxCat }()
	s.Equal(int64(16), runLegacyDispatch(2002, 301))
	s.mt.IndexCatalog = origIdxCat

	// 3. Narrow table hitting SegmentMaxRows (12M rows < 1 GiB bytes, maxRows = 4M) -> row-capped size = 3 GiB -> 3 clusters.
	Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.SwapTempValue("1")
	s.mt.Segments.SetSegment(302, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           302,
		CollectionID: s.collID,
		PartitionID:  s.partID,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    12_000_000,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: s.fieldID, Binlogs: []*datapb.Binlog{{LogID: 3201, LogSize: 256 << 20, MemorySize: 256 << 20}}},
		},
	}))
	defer s.mt.Segments.DropSegment(302)
	s.Equal(int64(3), runLegacyDispatch(2003, 302))
}
