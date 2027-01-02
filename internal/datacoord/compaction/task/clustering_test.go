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

package task

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestClusteringCompactionTaskSuite(t *testing.T) {
	suite.Run(t, new(ClusteringCompactionTaskSuite))
}

type ClusteringCompactionTaskSuite struct {
	suite.Suite

	mockID    atomic.Int64
	mockAlloc *allocator.MockAllocator
	meta      *meta.Meta
	dm        *compactionTaskTestMetas
	handler   *meta.NMockHandler

	analyzeScheduler task.GlobalScheduler
}

func (s *ClusteringCompactionTaskSuite) SetupTest() {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(""))
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	broker := broker.NewMockBroker(s.T())
	dm := &compactionTaskTestMetas{}
	mt, err := meta.NewMeta(ctx, catalog, cm, metacache.NewMetaStore(catalog), broker, loadCompactionTaskTestMetas(catalog, cm, dm))
	s.NoError(err)
	s.meta = mt
	s.dm = dm

	s.mockID.Store(time.Now().UnixMilli())
	s.mockAlloc = allocator.NewMockAllocator(s.T())
	s.mockAlloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(x int64) (int64, int64, error) {
		start := s.mockID.Load()
		end := s.mockID.Add(x)
		return start, end, nil
	}).Maybe()
	s.mockAlloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(ctx context.Context) (int64, error) {
		end := s.mockID.Add(1)
		return end, nil
	}).Maybe()

	s.handler = meta.NewNMockHandler(s.T())
	s.handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil).Maybe()
	// TODO @xiaocai2333: use mock cluster
	cluster := session.NewMockCluster(s.T())

	scheduler := task.NewGlobalTaskScheduler(ctx, cluster)
	s.analyzeScheduler = scheduler
}

func (s *ClusteringCompactionTaskSuite) SetupSubTest() {
	s.SetupTest()
}

func (s *ClusteringCompactionTaskSuite) TestClusteringCompactionSegmentMetaChange() {
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:    101,
			State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L1,
		},
	})
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:                    102,
			State:                 commonpb.SegmentState_Flushed,
			Level:                 datapb.SegmentLevel_L2,
			PartitionStatsVersion: 10000,
		},
	})
	task := s.generateBasicTask(false)

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().DropCompaction(mock.Anything, mock.Anything).Return(nil).Maybe()
	cluster.EXPECT().CreateCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

	seg11 := s.meta.GetSegment(context.TODO(), 101)
	s.Equal(datapb.SegmentLevel_L1, seg11.Level)
	seg21 := s.meta.GetSegment(context.TODO(), 102)
	s.Equal(datapb.SegmentLevel_L2, seg21.Level)
	s.Equal(int64(10000), seg21.PartitionStatsVersion)

	task.UpdateAndSaveTaskMeta(setResultSegments([]int64{103, 104}))
	// fake some compaction result segment
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:                    103,
			State:                 commonpb.SegmentState_Flushed,
			Level:                 datapb.SegmentLevel_L2,
			LastLevel:             datapb.SegmentLevel_L1,
			CreatedByCompaction:   true,
			PartitionStatsVersion: 10001,
		},
	})
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:                    104,
			State:                 commonpb.SegmentState_Flushed,
			Level:                 datapb.SegmentLevel_L2,
			LastLevel:             datapb.SegmentLevel_L1,
			CreatedByCompaction:   true,
			PartitionStatsVersion: 10001,
		},
	})

	err := task.doClean()
	s.NoError(err)

	s.Run("v2.4.x", func() {
		// fake some compaction result segment
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        101,
				State:     commonpb.SegmentState_Dropped,
				LastLevel: datapb.SegmentLevel_L1,
				Level:     datapb.SegmentLevel_L2,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Dropped,
				LastLevel:             datapb.SegmentLevel_L2,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})

		// fake some compaction result segment
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    103,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				CreatedByCompaction:   true,
				PartitionStatsVersion: 10001,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    104,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				CreatedByCompaction:   true,
				PartitionStatsVersion: 10001,
			},
		})

		task := s.generateBasicTask(false)
		task.GetTaskProto().InputSegments = []int64{101, 102}
		task.GetTaskProto().ResultSegments = []int64{103, 104}
		task.Clean()

		seg12 := s.meta.GetSegment(context.TODO(), 101)
		s.Equal(datapb.SegmentLevel_L1, seg12.Level)
		s.Equal(commonpb.SegmentState_Dropped, seg12.State)

		seg22 := s.meta.GetSegment(context.TODO(), 102)
		s.Equal(datapb.SegmentLevel_L2, seg22.Level)
		s.Equal(int64(10000), seg22.PartitionStatsVersion)
		s.Equal(commonpb.SegmentState_Dropped, seg22.State)

		seg32 := s.meta.GetSegment(context.TODO(), 103)
		s.Equal(datapb.SegmentLevel_L1, seg32.Level)
		s.Equal(int64(0), seg32.PartitionStatsVersion)
		s.Equal(commonpb.SegmentState_Flushed, seg32.State)

		seg42 := s.meta.GetSegment(context.TODO(), 104)
		s.Equal(datapb.SegmentLevel_L1, seg42.Level)
		s.Equal(int64(0), seg42.PartitionStatsVersion)
		s.Equal(commonpb.SegmentState_Flushed, seg42.State)
	})

	s.Run("v2.5.0", func() {
		// fake some compaction result segment
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    103,
				State:                 commonpb.SegmentState_Dropped,
				Level:                 datapb.SegmentLevel_L2,
				CreatedByCompaction:   true,
				PartitionStatsVersion: 10001,
				IsInvisible:           true,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    104,
				State:                 commonpb.SegmentState_Dropped,
				Level:                 datapb.SegmentLevel_L2,
				CreatedByCompaction:   true,
				PartitionStatsVersion: 10001,
				IsInvisible:           true,
			},
		})

		// fake some compaction result segment
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    105,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				CreatedByCompaction:   true,
				PartitionStatsVersion: 10001,
				IsInvisible:           true,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    106,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				CreatedByCompaction:   true,
				PartitionStatsVersion: 10001,
				IsInvisible:           true,
			},
		})

		task := s.generateBasicTask(false)
		task.GetTaskProto().InputSegments = []int64{101, 102}
		task.GetTaskProto().TmpSegments = []int64{103, 104}
		task.GetTaskProto().ResultSegments = []int64{105, 106}

		task.Clean()

		seg12 := s.meta.GetSegment(context.TODO(), 101)
		s.Equal(datapb.SegmentLevel_L1, seg12.Level)
		seg22 := s.meta.GetSegment(context.TODO(), 102)
		s.Equal(datapb.SegmentLevel_L2, seg22.Level)
		s.Equal(int64(10000), seg22.PartitionStatsVersion)

		seg32 := s.meta.GetSegment(context.TODO(), 103)
		s.Equal(datapb.SegmentLevel_L2, seg32.Level)
		s.Equal(commonpb.SegmentState_Dropped, seg32.State)
		s.True(seg32.IsInvisible)

		seg42 := s.meta.GetSegment(context.TODO(), 104)
		s.Equal(datapb.SegmentLevel_L2, seg42.Level)
		s.Equal(commonpb.SegmentState_Dropped, seg42.State)
		s.True(seg42.IsInvisible)

		seg52 := s.meta.GetSegment(context.TODO(), 105)
		s.Equal(datapb.SegmentLevel_L2, seg52.Level)
		s.Equal(int64(10001), seg52.PartitionStatsVersion)
		s.Equal(commonpb.SegmentState_Dropped, seg52.State)
		s.True(seg52.IsInvisible)

		seg62 := s.meta.GetSegment(context.TODO(), 106)
		s.Equal(datapb.SegmentLevel_L2, seg62.Level)
		s.Equal(int64(10001), seg62.PartitionStatsVersion)
		s.Equal(commonpb.SegmentState_Dropped, seg62.State)
		s.True(seg62.IsInvisible)
	})
}

func (s *ClusteringCompactionTaskSuite) generateBasicTask(vectorClusteringKey bool) *ClusteringCompactionTask {
	schema := ConstructClusteringSchema("TestClusteringCompactionTask", 32, true, vectorClusteringKey)
	var pk *schemapb.FieldSchema
	if vectorClusteringKey {
		pk = &schemapb.FieldSchema{
			FieldID:         101,
			Name:            FloatVecField,
			IsPrimaryKey:    false,
			DataType:        schemapb.DataType_FloatVector,
			IsClusteringKey: true,
		}
	} else {
		pk = &schemapb.FieldSchema{
			FieldID:         100,
			Name:            Int64Field,
			IsPrimaryKey:    true,
			DataType:        schemapb.DataType_Int64,
			AutoID:          true,
			IsClusteringKey: true,
		}
	}

	compactionTask := &datapb.CompactionTask{
		PlanID:       1,
		TriggerID:    19530,
		CollectionID: 1,
		PartitionID:  10,
		// The catalog rejects an empty key component, as in the partition
		// stats key {coll}/{part}/{channel}/{version}.
		Channel:            "ch-1",
		Type:               datapb.CompactionType_ClusteringCompaction,
		NodeID:             1,
		State:              datapb.CompactionTaskState_pipelining,
		Schema:             schema,
		ClusteringKeyField: pk,
		InputSegments:      []int64{101, 102},
		ResultSegments:     []int64{1000, 1100},
	}

	task := NewClusteringCompactionTask(compactionTask, s.mockAlloc, s.meta, s.dm.compactionTaskMeta, s.dm.indexMeta, s.dm.analyzeMeta, s.dm.partitionStatsMeta, partitionstats.NewPartitionStatsCleaner(s.meta.ChunkManager, s.meta.Catalog, s.dm.analyzeMeta, s.dm.partitionStatsMeta), s.handler, s.analyzeScheduler, index.NewTestVersionManager())
	task.maxRetryTimes = 0
	return task
}

func (s *ClusteringCompactionTaskSuite) TestProcessRetryLogic() {
	task := s.generateBasicTask(false)
	task.maxRetryTimes = 3
	// process pipelining fail
	cluster := session.NewMockCluster(s.T())
	task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
	s.Equal(int32(1), task.GetTaskProto().RetryTimes)
	task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
	s.Equal(int32(2), task.GetTaskProto().RetryTimes)
	task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
	s.Equal(int32(3), task.GetTaskProto().RetryTimes)
	s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
	task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
}

func (s *ClusteringCompactionTaskSuite) TestCreateTaskOnWorker() {
	s.Run("CreateTaskOnWorker fail, segment not found", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))
		cluster := session.NewMockCluster(s.T())
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	})

	s.Run("CreateTaskOnWorker succeed, scalar clustering key", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropCompaction(mock.Anything, mock.Anything).Return(nil).Maybe()
		cluster.EXPECT().CreateCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
	})

	s.Run("CreateTaskOnWorker succeed, vector clustering key", func() {
		task := s.generateBasicTask(true)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))
		cluster := session.NewMockCluster(s.T())
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		s.Equal(datapb.CompactionTaskState_analyzing, task.GetTaskProto().GetState())
	})
}

func (s *ClusteringCompactionTaskSuite) TestQueryTaskOnWorker() {
	s.Run("QueryTaskOnWorker, get compaction result fail", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(nil, merr.WrapErrNodeNotFound(1)).Once()
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
	})

	s.Run("QueryTaskOnWorker, compaction result not ready", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
			State: datapb.CompactionTaskState_executing,
		}, nil).Once()
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())

		cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(nil, nil).Once()
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
	})

	s.Run("QueryTaskOnWorker, scalar clustering key, compaction result ready", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
			State: datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{
				{
					SegmentID: 1000,
				},
				{
					SegmentID: 1001,
				},
			},
		}, nil).Once()
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_statistic, task.GetTaskProto().GetState())
	})

	s.Run("QueryTaskOnWorker, compaction result ready", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		// DropCompactionPlan fail
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
			State: datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{
				{
					SegmentID: 1000,
				},
				{
					SegmentID: 1001,
				},
			},
		}, nil).Once()
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_statistic, task.GetTaskProto().GetState())
	})
}

func (s *ClusteringCompactionTaskSuite) TestQueryTaskOnWorkerSkipAnalyzing() {
	s.Run("QueryTaskOnWorker skips when state is analyzing", func() {
		task := s.generateBasicTask(true) // vector clustering key
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_analyzing))
		cluster := session.NewMockCluster(s.T())
		// No QueryCompaction mock — if QueryTaskOnWorker calls it, the mock will panic.
		task.QueryTaskOnWorker(cluster)
		// State should remain analyzing, not be reset to pipelining.
		s.Equal(datapb.CompactionTaskState_analyzing, task.GetTaskProto().GetState())
	})
}

func (s *ClusteringCompactionTaskSuite) TestProcess() {
	s.Run("test process states", func() {
		testCases := []struct {
			state         datapb.CompactionTaskState
			processResult bool
		}{
			{state: datapb.CompactionTaskState_unknown, processResult: false},
			{state: datapb.CompactionTaskState_pipelining, processResult: false},
			{state: datapb.CompactionTaskState_executing, processResult: false},
			{state: datapb.CompactionTaskState_failed, processResult: true},
			{state: datapb.CompactionTaskState_timeout, processResult: true},
		}

		for _, tc := range testCases {
			task := s.generateBasicTask(false)
			task.UpdateAndSaveTaskMeta(SetState(tc.state))
			res := task.Process()
			s.Equal(tc.processResult, res)
		}
	})
}

func (s *ClusteringCompactionTaskSuite) TestExecutingState() {
	task := s.generateBasicTask(false)
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_failed,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	s.Equal("compaction failed in datanode", task.GetTaskProto().GetFailReason())

	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_failed,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())

	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_pipelining,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())

	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_completed,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())

	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{
			{
				SegmentID: 1000,
			},
			{
				SegmentID: 1001,
			},
		},
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
}

func (s *ClusteringCompactionTaskSuite) newIndexingTask() *ClusteringCompactionTask {
	s.T().Helper()
	task := s.generateBasicTask(false)
	plan := task.GetTaskProto()
	add := func(ids []int64, output bool) {
		s.T().Helper()
		for _, id := range ids {
			s.Require().NoError(s.meta.AddSegment(s.T().Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: id, CollectionID: plan.GetCollectionID(), PartitionID: plan.GetPartitionID(),
				InsertChannel: plan.GetChannel(), State: commonpb.SegmentState_Flushed, NumOfRows: 10,
				CreatedByCompaction: output, IsInvisible: output,
			})))
		}
	}
	add(plan.GetInputSegments(), false)
	add(plan.GetResultSegments(), true)
	s.Require().NoError(task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing)))
	return task
}

func (s *ClusteringCompactionTaskSuite) TestProcessIndexingState() {
	setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, "false")
	s.Run("collection has no index", func() {
		task := s.newIndexingTask()
		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_completed, task.GetTaskProto().GetState())
	})

	s.Run("collection has index, segment is not indexed", func() {
		task := s.newIndexingTask()
		err := s.dm.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 1,
			FieldID:      3,
			IndexID:      3,
		})
		s.NoError(err)

		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_indexing, task.GetTaskProto().GetState())
	})

	s.Run("collection has index, segment indexed", func() {
		task := s.newIndexingTask()
		err := s.dm.indexMeta.CreateIndex(context.TODO(), &model.Index{
			CollectionID: 1,
			FieldID:      3,
			IndexID:      3,
		})
		s.NoError(err)

		s.dm.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			IndexID:      3,
			SegmentID:    1000,
			CollectionID: 1,
			IndexState:   commonpb.IndexState_Finished,
		})
		s.dm.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			IndexID:      3,
			SegmentID:    1100,
			CollectionID: 1,
			IndexState:   commonpb.IndexState_Finished,
		})

		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_completed, task.GetTaskProto().GetState())
	})
}

func (s *ClusteringCompactionTaskSuite) TestCleanupPreservesSurvivingClusteringOutput() {
	setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, "false")
	task := s.newIndexingTask()
	ctx := s.T().Context()
	plan := task.GetTaskProto()
	first, second := plan.GetResultSegments()[0], plan.GetResultSegments()[1]
	s.Require().NoError(s.meta.UpdateSegmentsInfo(ctx,
		meta.SetSegmentIsInvisible(first, false),
		meta.UpdateSegmentPartitionStatsVersionOperator(first, plan.GetPlanID()),
		meta.UpdateStatusOperator(second, commonpb.SegmentState_Dropped)))

	s.Require().True(task.Process())
	s.Require().Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	s.Require().True(task.Clean())
	s.Equal(datapb.CompactionTaskState_cleaned, task.GetTaskProto().GetState())
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetTerminalState())
	for _, id := range plan.GetInputSegments() {
		s.Equal(commonpb.SegmentState_Dropped, s.meta.GetSegment(ctx, id).GetState())
	}
	s.Equal(commonpb.SegmentState_Flushed, s.meta.GetSegment(ctx, first).GetState())
	s.Equal(plan.GetPlanID(), s.meta.GetSegment(ctx, first).GetPartitionStatsVersion())
	s.True(s.meta.GetSegment(ctx, second).GetIsInvisible())
	s.Empty(s.dm.partitionStatsMeta.ListAllPartitionStatsInfos())
}

func (s *ClusteringCompactionTaskSuite) TestProcessAnalyzingState() {
	s.Run("analyze task not found", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_analyzing))
		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	})

	s.Run("analyze task failed", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_analyzing), setAnalyzeTaskID(7))
		t := &indexpb.AnalyzeTask{
			CollectionID: task.GetTaskProto().CollectionID,
			PartitionID:  task.GetTaskProto().PartitionID,
			FieldID:      task.GetTaskProto().ClusteringKeyField.FieldID,
			SegmentIDs:   task.GetTaskProto().InputSegments,
			TaskID:       7,
			State:        indexpb.JobState_JobStateFailed,
		}
		s.dm.analyzeMeta.AddAnalyzeTask(t)
		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	})

	s.Run("analyze task fake finish, vector not support", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_analyzing), setAnalyzeTaskID(7))
		t := &indexpb.AnalyzeTask{
			CollectionID:  task.GetTaskProto().CollectionID,
			PartitionID:   task.GetTaskProto().PartitionID,
			FieldID:       task.GetTaskProto().ClusteringKeyField.FieldID,
			SegmentIDs:    task.GetTaskProto().InputSegments,
			TaskID:        7,
			State:         indexpb.JobState_JobStateFinished,
			CentroidsFile: "",
		}
		s.dm.analyzeMeta.AddAnalyzeTask(t)
		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	})

	s.Run("analyze task finished", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_analyzing), setAnalyzeTaskID(7))
		t := &indexpb.AnalyzeTask{
			CollectionID:  task.GetTaskProto().CollectionID,
			PartitionID:   task.GetTaskProto().PartitionID,
			FieldID:       task.GetTaskProto().ClusteringKeyField.FieldID,
			SegmentIDs:    task.GetTaskProto().InputSegments,
			TaskID:        7,
			State:         indexpb.JobState_JobStateFinished,
			CentroidsFile: "somewhere",
		}
		s.dm.analyzeMeta.AddAnalyzeTask(t)
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})

		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
	})
}

// fix: https://github.com/milvus-io/milvus/issues/35110
func (s *ClusteringCompactionTaskSuite) TestCompleteTask() {
	setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, "false")
	task := s.newIndexingTask()
	s.Require().NoError(task.completeTask())
	partitionStats := s.dm.partitionStatsMeta.GetPartitionStats(task.GetTaskProto().GetCollectionID(), task.GetTaskProto().GetPartitionID(), task.GetTaskProto().GetChannel(), task.GetTaskProto().GetPlanID())
	s.True(partitionStats.GetCommitTime() > time.Now().Add(-2*time.Second).Unix())
}

const (
	FloatVecField = "floatVecField"
)

func ConstructClusteringSchema(collection string, dim int, autoID bool, vectorClusteringKey bool, fields ...*schemapb.FieldSchema) *schemapb.CollectionSchema {
	// if fields are specified, construct it
	if len(fields) > 0 {
		return &schemapb.CollectionSchema{
			Name:   collection,
			AutoID: autoID,
			Fields: fields,
		}
	}

	// if no field is specified, use default
	pk := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         Int64Field,
		IsPrimaryKey: true,
		Description:  "",
		DataType:     schemapb.DataType_Int64,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       autoID,
	}
	fVec := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         FloatVecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: fmt.Sprintf("%d", dim),
			},
		},
		IndexParams: nil,
	}

	if vectorClusteringKey {
		pk.IsClusteringKey = true
	} else {
		fVec.IsClusteringKey = true
	}

	return &schemapb.CollectionSchema{
		Name:   collection,
		AutoID: autoID,
		Fields: []*schemapb.FieldSchema{pk, fVec},
	}
}

func (s *ClusteringCompactionTaskSuite) TestProcessStatsState() {
	s.Run("compaction to not exist", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(task.GetTaskProto().GetResultSegments()))
		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_statistic, task.GetTaskProto().GetState())
		s.Equal(int32(0), task.GetTaskProto().RetryTimes)
	})

	s.Run("partition stats file not exist", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(task.GetTaskProto().GetResultSegments()))
		task.maxRetryTimes = 3

		for _, segID := range task.GetTaskProto().GetTmpSegments() {
			err := s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:    segID,
					State: commonpb.SegmentState_Flushed,
					Level: datapb.SegmentLevel_L1,
				},
			})
			s.NoError(err)

			err = s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:             segID * 100,
					State:          commonpb.SegmentState_Flushed,
					Level:          datapb.SegmentLevel_L1,
					CompactionFrom: []int64{segID},
					IsSorted:       true,
				},
			})
			s.NoError(err)
		}

		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_statistic, task.GetTaskProto().GetState())
		s.Equal(int32(1), task.GetTaskProto().RetryTimes)
	})

	s.Run("partition stats deserialize failed", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(task.GetTaskProto().GetResultSegments()))
		task.maxRetryTimes = 3

		for _, segID := range task.GetTaskProto().GetTmpSegments() {
			err := s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:    segID,
					State: commonpb.SegmentState_Flushed,
					Level: datapb.SegmentLevel_L1,
				},
			})
			s.NoError(err)

			err = s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:             segID * 100,
					State:          commonpb.SegmentState_Flushed,
					Level:          datapb.SegmentLevel_L1,
					CompactionFrom: []int64{segID},
					IsSorted:       true,
				},
			})
			s.NoError(err)
		}

		chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
		cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())
		s.NoError(err)
		partitionStatsFile := path.Join(cli.RootPath(), common.PartitionStatsPath,
			metautil.JoinIDPath(task.GetTaskProto().GetCollectionID(), task.GetTaskProto().GetPartitionID()), task.GetTaskProto().GetChannel(),
			strconv.FormatInt(task.GetTaskProto().GetPlanID(), 10))

		defer func() {
			cli.Remove(context.Background(), partitionStatsFile)
		}()

		err = cli.Write(context.Background(), partitionStatsFile, []byte("hahaha"))
		s.NoError(err)

		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_statistic, task.GetTaskProto().GetState())
		s.Equal(int32(1), task.GetTaskProto().RetryTimes)
	})

	s.Run("normal case", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(task.GetTaskProto().GetResultSegments()))
		task.maxRetryTimes = 3

		for _, segID := range task.GetTaskProto().GetTmpSegments() {
			err := s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:    segID,
					State: commonpb.SegmentState_Flushed,
					Level: datapb.SegmentLevel_L1,
				},
			})
			s.NoError(err)

			err = s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:             segID * 100,
					State:          commonpb.SegmentState_Flushed,
					Level:          datapb.SegmentLevel_L1,
					CompactionFrom: []int64{segID},
					IsSorted:       true,
				},
			})
			s.NoError(err)
		}

		chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
		cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())
		s.NoError(err)
		partitionStatsFile := path.Join(cli.RootPath(), common.PartitionStatsPath,
			metautil.JoinIDPath(task.GetTaskProto().GetCollectionID(), task.GetTaskProto().GetPartitionID()), task.GetTaskProto().GetChannel(),
			strconv.FormatInt(task.GetTaskProto().GetPlanID(), 10))

		defer func() {
			cli.Remove(context.Background(), partitionStatsFile)
		}()

		partitionStats := &storage.PartitionStatsSnapshot{
			SegmentStats: make(map[int64]storage.SegmentStats),
			Version:      task.GetTaskProto().GetPlanID(),
		}

		for _, segID := range task.GetTaskProto().GetTmpSegments() {
			partitionStats.SegmentStats[segID] = storage.SegmentStats{
				FieldStats: []storage.FieldStats{
					{
						FieldID: 101,
					},
				},
				NumRows: 10000,
			}
		}

		partitionStatsBytes, err := storage.SerializePartitionStatsSnapshot(partitionStats)
		s.NoError(err)

		err = cli.Write(context.Background(), partitionStatsFile, partitionStatsBytes)
		s.NoError(err)

		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_indexing, task.GetTaskProto().GetState())
		s.Equal(int32(0), task.GetTaskProto().RetryTimes)
	})

	s.Run("not enable stats task", func() {
		Params.Save(Params.DataCoordCfg.EnableSortCompaction.Key, "false")
		defer Params.Reset(Params.DataCoordCfg.EnableSortCompaction.Key)
		meta.DrainBuildIndexChForTest()
		defer meta.DrainBuildIndexChForTest()
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_statistic), setTmpSegments(task.GetTaskProto().GetResultSegments()), setResultSegments(nil))
		task.maxRetryTimes = 3
		expectedSegments := append([]UniqueID{}, task.GetTaskProto().GetTmpSegments()...)

		s.False(task.Process())
		s.Equal(datapb.CompactionTaskState_indexing, task.GetTaskProto().GetState())
		s.Equal(int32(0), task.GetTaskProto().RetryTimes)
		meta.AssertBuildIndexEvents(s.T(), expectedSegments...)
	})
}

// The retryable-failure requeue must be recoverable in BOTH partial-failure
// orders. It persists first and produces no worker-side effect, so a failed
// meta write leaves the worker still holding the failed task with its
// FailStatus and the next poll simply redoes the transition; the stale plan on
// the previous node is dropped idempotently by doCompact right before the
// resubmission, so a drop failure there is only a retry, never a terminal
// state.
func (s *ClusteringCompactionTaskSuite) TestRetryableWorkerFailureRequeueIsRecoverable() {
	retryableResult := func() *datapb.CompactionPlanResult {
		return &datapb.CompactionPlanResult{
			PlanID:     1,
			State:      datapb.CompactionTaskState_failed,
			FailStatus: merr.Status(merr.SegcoreError(2034, "mem allocate failed")),
		}
	}

	s.Run("meta write fails: task untouched, next poll retries and succeeds", func() {
		task := s.generateBasicTask(false)
		task.maxRetryTimes = 3
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing), SetNodeID(7))
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
		s.Equal(int32(0), task.GetTaskProto().GetRetryTimes())

		// Fault-inject: the FIRST persistence attempt fails (transient etcd),
		// the second succeeds. No DropCompaction may be issued in this branch --
		// the worker keeps the failed entry until doCompact drops it.
		realCatalog := s.dm.compactionTaskMeta.catalog
		failing := catalogmocks.NewGenericCatalog(s.T())
		calls := 0
		failing.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.CompactionTaskType)).RunAndReturn(catalogmocks.OnSaved(func(ctx context.Context, t *datapb.CompactionTask) error {
			calls++
			if calls == 1 {
				return merr.WrapErrIoFailed("etcd", errors.New("transient unavailability"))
			}
			return realCatalog.Update(ctx, metastore.SaveCompactionTask(t))
		}))
		s.dm.compactionTaskMeta.catalog = failing
		defer func() { s.dm.compactionTaskMeta.catalog = realCatalog }()

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(retryableResult(), nil).Times(2)
		// Deliberately NO DropCompaction expectation: mockery would fail the
		// test if the requeue branch issued one.

		// Poll 1: persistence fails -> in-memory task must remain exactly as
		// it was (executing on node 7, RetryTimes 0), NOT terminally failed.
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
		s.Equal(int64(7), task.GetTaskProto().GetNodeID())
		s.Equal(int32(0), task.GetTaskProto().GetRetryTimes())
		s.Empty(task.GetTaskProto().GetFailReason())

		// Poll 2: the worker still holds the FailStatus, so the same branch
		// runs again and this time persists the requeue.
		task.QueryTaskOnWorker(cluster)
		s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
		s.Equal(int32(1), task.GetTaskProto().GetRetryTimes())
		// The previous node is kept so doCompact knows where to drop.
		s.Equal(int64(7), task.GetTaskProto().GetNodeID())
	})

	s.Run("resubmission drops the stale plan on the previous node first", func() {
		task := s.generateBasicTask(false)
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(7), setRetryTimes(1))

		cluster := session.NewMockCluster(s.T())
		// Order matters: the drop on the previous node precedes the create.
		var seq []string
		cluster.EXPECT().DropCompaction(int64(7), int64(1)).RunAndReturn(func(nodeID, planID int64) error {
			seq = append(seq, "drop")
			return nil
		})
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(nodeID int64, plan *datapb.CompactionPlan, collectionID int64, _ taskcommon.Resource) error {
				seq = append(seq, "create")
				return nil
			})

		s.NoError(task.doCompact(9, cluster, task.GetTaskResource()))
		s.Equal([]string{"drop", "create"}, seq)
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
		s.Equal(int64(9), task.GetTaskProto().GetNodeID())
	})

	s.Run("drop failure at resubmission is not terminal", func() {
		task := s.generateBasicTask(false)
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(7), setRetryTimes(1))

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropCompaction(int64(7), int64(1)).Return(errors.New("old node unreachable"))
		// The create still proceeds; if it lands on another node the stale
		// entry is harmless, if it is rejected as a duplicate retryOnError
		// brings the task back for another attempt.
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil)

		s.NoError(task.doCompact(9, cluster, task.GetTaskResource()))
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
	})

	s.Run("create failure keeps the previous node so the next attempt still drops", func() {
		task := s.generateBasicTask(false)
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(7), setRetryTimes(1))

		// Attempt 1: the drop fails AND the same-node resubmission is rejected
		// as a duplicate. The previous node must survive in the meta.
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropCompaction(int64(7), int64(1)).Return(errors.New("rpc blip")).Once()
		cluster.EXPECT().CreateCompaction(int64(7), mock.Anything, mock.Anything, mock.Anything).
			Return(merr.WrapErrCompactionPlanConflict("duplicated plan")).Once()
		s.Error(task.doCompact(7, cluster, task.GetTaskResource()))
		s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
		s.Equal(int64(7), task.GetTaskProto().GetNodeID())

		// Attempt 2: because the node was kept, the drop runs again; this time
		// it succeeds and so does the resubmission.
		cluster.EXPECT().DropCompaction(int64(7), int64(1)).Return(nil).Once()
		cluster.EXPECT().CreateCompaction(int64(7), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		s.NoError(task.doCompact(7, cluster, task.GetTaskResource()))
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
	})

	s.Run("drop still runs when RetryTimes was reset to zero", func() {
		// Process's state-change refresh applies setRetryTimes(0) and can
		// interleave with the scheduler-side requeue; the drop gate must not
		// depend on RetryTimes.
		task := s.generateBasicTask(false)
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(7), setRetryTimes(0))

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropCompaction(int64(7), int64(1)).Return(nil).Once()
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		s.NoError(task.doCompact(9, cluster, task.GetTaskResource()))
		s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
	})

	s.Run("fresh task never issues a drop", func() {
		task := s.generateBasicTask(false)
		// Fresh: no previous node. generateBasicTask sets NodeID 1, so reset it
		// to the proto zero value a task straight from the trigger carries.
		task.UpdateAndSaveTaskMeta(SetNodeID(0))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:    101,
				State: commonpb.SegmentState_Flushed,
				Level: datapb.SegmentLevel_L1,
			},
		})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    102,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L2,
				PartitionStatsVersion: 10000,
			},
		})
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))

		cluster := session.NewMockCluster(s.T())
		// No DropCompaction expectation: mockery fails the test if one fires.
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil)
		s.NoError(task.doCompact(9, cluster, task.GetTaskResource()))
	})
}

func (s *ClusteringCompactionTaskSuite) TestProcessIndexingWaitsForJSONCastSchema() {
	setSegmentChangeTestParam(s.T(), &Params.DataCoordCfg.SegmentChangeEnabled, "false")
	for _, fieldType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_JSON} {
		s.Run(fieldType.String(), func() {
			task := s.newIndexingTask()
			s.Require().NoError(s.dm.indexMeta.CreateIndex(context.Background(), &model.Index{
				CollectionID: 1, FieldID: 3, IndexID: 3, IndexName: "candidate",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
					{Key: common.JSONCastTypeKey, Value: "JSON"},
				},
			}))
			var schema *schemapb.CollectionSchema
			s.dm.indexMeta.SetCollectionSchemaGetter(func(int64) *schemapb.CollectionSchema { return schema })
			s.False(task.Process(), "missing schema must not complete clustering")
			s.Equal(datapb.CompactionTaskState_indexing, task.GetTaskProto().GetState())
			schema = &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 3, DataType: fieldType}}}
			if fieldType == schemapb.DataType_Int64 {
				s.False(task.Process(), "ordinary scalar index still needs a completed build")
				for _, segmentID := range task.GetTaskProto().GetResultSegments() {
					s.dm.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
						CollectionID: 1, SegmentID: segmentID, IndexID: 3, IndexState: commonpb.IndexState_Finished,
					})
				}
			}
			s.True(task.Process())
			s.Equal(datapb.CompactionTaskState_completed, task.GetTaskProto().GetState())
		})
	}
}

func TestClusteringCompactionTask_RetryOnErrorIgnoresCompactionBlocked(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	prot := &stubSnapshotCompactionProtection{
		collectionBlocked: true,
		protectedSegments: map[int64]bool{101: true},
	}
	mt.CompactionProtection = prot
	require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            101,
			CollectionID:  10,
			PartitionID:   1,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L1,
			State:         commonpb.SegmentState_Flushed,
		},
	}))
	taskMeta := NewCompactionTaskMetaOverCatalog(mt.Catalog)
	task := NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:        77,
		TriggerID:     1,
		CollectionID:  10,
		PartitionID:   1,
		Channel:       "ch-1",
		Type:          datapb.CompactionType_ClusteringCompaction,
		State:         datapb.CompactionTaskState_indexing,
		InputSegments: []int64{101},
	}, nil, mt, taskMeta, nil, nil, nil, nil, nil, nil, nil)
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, task.GetTaskProto()))

	transientErr := mt.ValidateSegmentStateBeforeCompleteCompactionMutation(task.GetTaskProto())
	require.True(t, meta.IsTransientSnapshotCompactionBlock(transientErr))
	require.False(t, meta.IsSnapshotSegmentProtected(transientErr))
	for i := 0; i < 5; i++ {
		task.retryOnError(transientErr)
	}
	require.Equal(t, datapb.CompactionTaskState_indexing, task.GetTaskProto().GetState())
	require.Zero(t, task.GetTaskProto().GetRetryTimes())
	require.Empty(t, task.GetTaskProto().GetFailReason())

	// Long-lived committed snapshot segment TTL must fail the task immediately
	// instead of keeping channel/slot exclusions pinned until TTL expires.
	prot.collectionBlocked = false
	ttlErr := mt.ValidateSegmentStateBeforeCompleteCompactionMutation(task.GetTaskProto())
	require.ErrorIs(t, ttlErr, merr.ErrCompactionBlocked)
	require.True(t, meta.IsSnapshotSegmentProtected(ttlErr))
	require.False(t, meta.IsTransientSnapshotCompactionBlock(ttlErr))
	task.retryOnError(ttlErr)
	require.Equal(t, datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	require.NotEmpty(t, task.GetTaskProto().GetFailReason())
}

type stubClusteringHandler struct {
	meta.Handler
}

func (stubClusteringHandler) GetCollection(_ context.Context, collectionID int64) (*meta.CollectionInfo, error) {
	return &meta.CollectionInfo{ID: collectionID}, nil
}

func TestClusteringCompactionTask_PartialDirectPublishSurvivesCleanupAndRestart(t *testing.T) {
	t.Run("second_chunk_fails_then_cleanup_finishes_publish_and_reload_intact", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		for _, seg := range []*datapb.SegmentInfo{
			{ID: 100, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 101, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 200, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CreatedByCompaction: true, IsInvisible: true},
		} {
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(seg)))
		}
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		taskMeta := NewCompactionTaskMetaOverCatalog(mt.Catalog)
		indexMeta := index.NewSegmentIndexMeta(mt.Catalog)
		cTask := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             99,
			TriggerID:          1,
			CollectionID:       10,
			PartitionID:        1,
			Channel:            "ch-1",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_indexing,
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			InputSegments:      []int64{100, 101},
			ResultSegments:     []int64{200},
		}, nil, mt, taskMeta, indexMeta, nil, psMeta, nil, stubClusteringHandler{}, nil, nil)
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, cTask.GetTaskProto()))

		// Inject a chunked AlterSegments failure: first chunk persists visible
		// output 200 and dropped input 100, second chunk (input 101) fails with
		// non-retryable ErrIoFailed.
		var origAlter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
		failedOnce := false
		alterPatch := mockey.Mock(metastore.AlterSegments).Origin(&origAlter).To(
			func(callCtx context.Context, cat metastore.GenericCatalog, segs []*datapb.SegmentInfo, binlogs ...metastore.BinlogsIncrement) error {
				if !failedOnce && len(segs) == 3 {
					failedOnce = true
					require.NoError(t, origAlter(callCtx, cat, segs[:2], binlogs...))
					return merr.WrapErrIoFailedReason("second chunk etcd failure")
				}
				return origAlter(callCtx, cat, segs, binlogs...)
			}).Build()
		defer alterPatch.UnPatch()

		// Process must NOT fail the task into output-dropping cleanup on partial write.
		require.False(t, cTask.Process())
		require.Equal(t, datapb.CompactionTaskState_indexing, cTask.GetTaskProto().GetState())
		require.Zero(t, cTask.GetTaskProto().GetRetryTimes())

		mt.CompactionProtection = &stubSnapshotCompactionProtection{protectedSegments: map[int64]bool{101: true}}
		require.NoError(t, cTask.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason("forced")))
		require.NoError(t, cTask.doClean())
		require.Equal(t, datapb.CompactionTaskState_cleaned, cTask.GetTaskProto().GetState())

		// Reload persisted segments from catalog to simulate DataCoord restart:
		// data must be intact and appear exactly once (output 200 visible, 100 & 101 dropped).
		persisted, err := metastore.ListValues[*datapb.SegmentInfo](ctx, mt.Catalog, metastore.SegmentType, []string{"10", "1"})
		require.NoError(t, err)
		byID := make(map[int64]*datapb.SegmentInfo, len(persisted))
		for _, seg := range persisted {
			byID[seg.GetID()] = seg
		}
		require.Equal(t, commonpb.SegmentState_Dropped, byID[100].GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, byID[101].GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, byID[200].GetState())
		require.False(t, byID[200].GetIsInvisible())
		require.EqualValues(t, 99, byID[200].GetPartitionStatsVersion())
	})

	t.Run("lost_response_after_full_commit_completes_without_dropping_outputs", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		for _, seg := range []*datapb.SegmentInfo{
			{ID: 100, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 200, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CreatedByCompaction: true, IsInvisible: true},
		} {
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(seg)))
		}
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		taskMeta := NewCompactionTaskMetaOverCatalog(mt.Catalog)
		indexMeta := index.NewSegmentIndexMeta(mt.Catalog)
		cTask := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             100,
			TriggerID:          1,
			CollectionID:       10,
			PartitionID:        1,
			Channel:            "ch-1",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_indexing,
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			InputSegments:      []int64{100},
			ResultSegments:     []int64{200},
		}, nil, mt, taskMeta, indexMeta, nil, psMeta, nil, stubClusteringHandler{}, nil, nil)
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, cTask.GetTaskProto()))

		var origAlter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
		alterPatch := mockey.Mock(metastore.AlterSegments).Origin(&origAlter).To(
			func(callCtx context.Context, cat metastore.GenericCatalog, segs []*datapb.SegmentInfo, binlogs ...metastore.BinlogsIncrement) error {
				require.NoError(t, origAlter(callCtx, cat, segs, binlogs...))
				return merr.WrapErrIoFailedReason("response lost after commit")
			}).Build()
		defer alterPatch.UnPatch()

		require.True(t, cTask.Process())
		require.Equal(t, datapb.CompactionTaskState_completed, cTask.GetTaskProto().GetState())

		persisted, err := metastore.ListValues[*datapb.SegmentInfo](ctx, mt.Catalog, metastore.SegmentType, []string{"10", "1"})
		require.NoError(t, err)
		byID := make(map[int64]*datapb.SegmentInfo, len(persisted))
		for _, seg := range persisted {
			byID[seg.GetID()] = seg
		}
		require.Equal(t, commonpb.SegmentState_Dropped, byID[100].GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, byID[200].GetState())
		require.False(t, byID[200].GetIsInvisible())
		require.EqualValues(t, 100, byID[200].GetPartitionStatsVersion())
	})

	t.Run("cleanup_refuses_to_drop_outputs_when_durable_check_fails", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		for _, seg := range []*datapb.SegmentInfo{
			{ID: 100, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 200, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CreatedByCompaction: true, IsInvisible: true},
		} {
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(seg)))
		}
		taskMeta := NewCompactionTaskMetaOverCatalog(mt.Catalog)
		cTask := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             101,
			TriggerID:          1,
			CollectionID:       10,
			PartitionID:        1,
			Channel:            "ch-1",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_failed,
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			InputSegments:      []int64{100},
			ResultSegments:     []int64{200},
		}, nil, mt, taskMeta, nil, nil, nil, nil, nil, nil, nil)
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, cTask.GetTaskProto()))

		listPatch := mockey.Mock(metastore.ListValues[*datapb.SegmentInfo]).Return(nil, merr.ErrServiceUnavailable).Build()
		defer listPatch.UnPatch()

		require.ErrorIs(t, cTask.doClean(), merr.ErrServiceUnavailable)
		require.Equal(t, datapb.CompactionTaskState_failed, cTask.GetTaskProto().GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(ctx, 200).GetState(), "output segment must not be dropped when durable state cannot be verified")
	})
}

func TestClusteringCompactionTask_QueryTaskOnWorkerSnapshotBarrierVsLongLivedTTL(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	prot := &stubSnapshotCompactionProtection{
		collectionBlocked: true,
		protectedSegments: map[int64]bool{101: true},
	}
	mt.CompactionProtection = prot
	require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            101,
			CollectionID:  10,
			PartitionID:   1,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L1,
			State:         commonpb.SegmentState_Flushed,
		},
	}))
	taskMeta := NewCompactionTaskMetaOverCatalog(mt.Catalog)
	cTask := NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:        902,
		TriggerID:     1,
		CollectionID:  10,
		PartitionID:   1,
		Channel:       "ch-1",
		Type:          datapb.CompactionType_ClusteringCompaction,
		State:         datapb.CompactionTaskState_executing,
		NodeID:        11,
		InputSegments: []int64{101},
	}, nil, mt, taskMeta, nil, nil, nil, nil, nil, nil, nil)
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, cTask.GetTaskProto()))

	cluster := &mockSnapshotCluster{}
	queryPatch := mockey.Mock((*mockSnapshotCluster).QueryCompaction).Return(
		&datapb.CompactionPlanResult{
			PlanID:   902,
			State:    datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{{SegmentID: 202}},
		}, nil).Build()
	defer queryPatch.UnPatch()

	// Transient materialization barrier keeps clustering waiting in executing.
	cTask.QueryTaskOnWorker(cluster)
	require.Equal(t, datapb.CompactionTaskState_executing, cTask.GetTaskProto().GetState())

	// Committed snapshot segment TTL fails clustering out of executing.
	prot.collectionBlocked = false
	cTask.QueryTaskOnWorker(cluster)
	require.Equal(t, datapb.CompactionTaskState_failed, cTask.GetTaskProto().GetState())
}

type nonPublisherCompactionMeta struct {
	meta.CompactionMeta
}

func (nonPublisherCompactionMeta) CompactionContext() context.Context {
	return context.Background()
}

func (nonPublisherCompactionMeta) StageAdmittedChange(context.Context, *model.SegmentChangeGroup, bool, ...meta.UpdateOperator) (*model.SegmentChangeGroup, bool, error) {
	return nil, false, nil
}

func TestClusteringCompactionTask_CompleteTaskRequiresPublisher(t *testing.T) {
	task := NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:       78,
		TriggerID:    1,
		CollectionID: 10,
		PartitionID:  1,
		Channel:      "ch-1",
		Type:         datapb.CompactionType_ClusteringCompaction,
		State:        datapb.CompactionTaskState_indexing,
	}, nil, nonPublisherCompactionMeta{}, nil, nil, nil, nil, nil, nil, nil, nil)

	err := task.completeTask()
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
