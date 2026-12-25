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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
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
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	broker := broker.NewMockBroker(s.T())
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(nil, nil)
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
	cluster.EXPECT().CreateCompaction(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	task.CreateTaskOnWorker(1, cluster)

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
		PlanID:             1,
		TriggerID:          19530,
		CollectionID:       1,
		PartitionID:        10,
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

// newNamespaceClusteringTask builds a clustering task whose plan would be routed to the
// namespace compactor on the DataNode (text index is built inline for sorted-by-namespace outputs).
func (s *ClusteringCompactionTaskSuite) newNamespaceClusteringTask(enableNamespace bool, fileResourceIDs []int64) *ClusteringCompactionTask {
	for _, segID := range []int64{101, 102} {
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  1,
			PartitionID:   10,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
		}})
	}

	schema := ConstructClusteringSchema("TestNamespaceClustering", 32, true, false)
	schema.EnableNamespace = enableNamespace
	schema.FileResourceIds = fileResourceIDs

	compactionTask := &datapb.CompactionTask{
		PlanID:        1,
		TriggerID:     19530,
		CollectionID:  1,
		PartitionID:   10,
		Type:          datapb.CompactionType_ClusteringCompaction,
		NodeID:        1,
		State:         datapb.CompactionTaskState_pipelining,
		Schema:        schema,
		InputSegments: []int64{101, 102},
		ClusteringKeyField: &schemapb.FieldSchema{
			FieldID:         100,
			Name:            Int64Field,
			IsPrimaryKey:    true,
			DataType:        schemapb.DataType_Int64,
			IsClusteringKey: true,
		},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 1, End: 100},
	}
	return NewClusteringCompactionTask(compactionTask, s.mockAlloc, s.meta, s.dm.compactionTaskMeta, s.dm.indexMeta, s.dm.analyzeMeta, s.dm.partitionStatsMeta, partitionstats.NewPartitionStatsCleaner(s.meta.ChunkManager, s.meta.Catalog, s.dm.analyzeMeta, s.dm.partitionStatsMeta), s.handler, s.analyzeScheduler, index.NewTestVersionManager())
}

func (s *ClusteringCompactionTaskSuite) TestBuildCompactionRequest_NamespaceFileResources() {
	expectedResources := []*internalpb.FileResourceInfo{
		{Id: 7, Name: "dict", Path: "dict.jieba"},
	}

	mockVer := mockey.Mock((*index.VersionManagerImpl).ResolveScalarIndexVersion).Return(int32(42)).Build()
	defer mockVer.UnPatch()

	s.Run("namespace_enabled_ref_mode", func() {
		paramtable.Get().Save(Params.CommonCfg.DNFileResourceMode.Key, "ref")
		s.T().Cleanup(func() {
			paramtable.Get().Reset(Params.CommonCfg.DNFileResourceMode.Key)
		})
		resourceBroker := broker.NewMockBroker(s.T())
		resourceBroker.EXPECT().GetFileResources(mock.Anything, int64(7)).Return(expectedResources, nil)
		s.meta.Broker = resourceBroker
		task := s.newNamespaceClusteringTask(true, []int64{7})
		plan, err := task.BuildCompactionRequest()
		s.Require().NoError(err)
		s.Equal(expectedResources, plan.GetFileResources())
		s.Equal(int32(42), plan.GetCurrentScalarIndexVersion(),
			"clustering plan must carry CurrentScalarIndexVersion for inline text index metadata")
	})

	s.Run("namespace_enabled_sync_mode_skips_file_resources", func() {
		paramtable.Get().Save(Params.CommonCfg.DNFileResourceMode.Key, "sync")
		s.T().Cleanup(func() {
			paramtable.Get().Reset(Params.CommonCfg.DNFileResourceMode.Key)
		})
		task := s.newNamespaceClusteringTask(true, []int64{7})
		plan, err := task.BuildCompactionRequest()
		s.Require().NoError(err)
		s.Empty(plan.GetFileResources())
		s.Equal(int32(42), plan.GetCurrentScalarIndexVersion())
	})

	s.Run("namespace_disabled_skips_file_resources", func() {
		paramtable.Get().Save(Params.CommonCfg.DNFileResourceMode.Key, "ref")
		s.T().Cleanup(func() {
			paramtable.Get().Reset(Params.CommonCfg.DNFileResourceMode.Key)
		})
		task := s.newNamespaceClusteringTask(false, []int64{7})
		plan, err := task.BuildCompactionRequest()
		s.Require().NoError(err)
		s.Empty(plan.GetFileResources(),
			"non-namespace clustering does not build text index inline, so no FileResources are fetched")
		s.Equal(int32(42), plan.GetCurrentScalarIndexVersion())
	})
}

func (s *ClusteringCompactionTaskSuite) TestProcessRetryLogic() {
	task := s.generateBasicTask(false)
	task.maxRetryTimes = 3
	// process pipelining fail
	cluster := session.NewMockCluster(s.T())
	task.CreateTaskOnWorker(1, cluster)
	s.Equal(int32(1), task.GetTaskProto().RetryTimes)
	task.CreateTaskOnWorker(1, cluster)
	s.Equal(int32(2), task.GetTaskProto().RetryTimes)
	task.CreateTaskOnWorker(1, cluster)
	s.Equal(int32(3), task.GetTaskProto().RetryTimes)
	s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
	task.CreateTaskOnWorker(1, cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
}

func (s *ClusteringCompactionTaskSuite) TestCreateTaskOnWorker() {
	s.Run("CreateTaskOnWorker fail, segment not found", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining))
		cluster := session.NewMockCluster(s.T())
		task.CreateTaskOnWorker(1, cluster)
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
		cluster.EXPECT().CreateCompaction(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		task.CreateTaskOnWorker(1, cluster)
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
		task.CreateTaskOnWorker(1, cluster)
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

	s.Run("QueryTaskOnWorker, compaction result ready with ignored tails", func() {
		task := s.generateBasicTask(true)
		taskProto := task.GetTaskProto()
		taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail
		task.taskProto.Store(taskProto)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:                    101,
				State:                 commonpb.SegmentState_Flushed,
				Level:                 datapb.SegmentLevel_L1,
				IsTail:                true,
				PartitionStatsVersion: 10000,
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
			},
			IgnoredInputSegments: []int64{101},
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
	task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_failed,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	s.Equal("compaction failed in datanode", task.GetTaskProto().GetFailReason())

	task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_failed,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())

	task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_pipelining,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())

	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_completed,
	}, nil).Once()
	task.QueryTaskOnWorker(cluster)
	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())

	task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))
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

func (s *ClusteringCompactionTaskSuite) TestProcessIndexingState() {
	s.Run("collection has no index", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing))
		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_completed, task.GetTaskProto().GetState())
	})

	s.Run("collection has index, segment is not indexed", func() {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing))

		task.UpdateAndSaveTaskMeta(setResultSegments([]int64{10, 11}))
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
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing))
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

	s.Run("analyze task fake finish, skipped by analyze", func() {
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
			FailReason:    "data skew! skip clustering: segcore pretend finished[segcoreCode=2033]",
		}
		s.dm.analyzeMeta.AddAnalyzeTask(t)
		s.True(task.Process())
		s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
		s.Contains(task.GetTaskProto().GetFailReason(), "clustering compaction skipped by analyze")
		s.Contains(task.GetTaskProto().GetFailReason(), "data skew")
		s.NotContains(task.GetTaskProto().GetFailReason(), "vector field clustering compaction is not supported")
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
	task := s.generateBasicTask(false)
	task.completeTask()
	partitionStats := s.dm.partitionStatsMeta.GetPartitionStats(task.GetTaskProto().GetCollectionID(), task.GetTaskProto().GetPartitionID(), task.GetTaskProto().GetChannel(), task.GetTaskProto().GetPlanID())
	s.True(partitionStats.GetCommitTime() > time.Now().Add(-2*time.Second).Unix())

	// check merge partition stats in tail mode
	theTask := s.generateBasicTask(false)
	taskProto := theTask.GetTaskProto()
	taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail
	theTask.taskProto.Store(taskProto)
	chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
	cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())
	s.NoError(err)
	partitionStatsFile := path.Join(cli.RootPath(), common.PartitionStatsPath,
		metautil.JoinIDPath(theTask.GetTaskProto().GetCollectionID(), theTask.GetTaskProto().GetPartitionID()), theTask.GetTaskProto().GetChannel(),
		strconv.FormatInt(theTask.GetTaskProto().GetPlanID(), 10))

	defer func() {
		cli.Remove(context.Background(), partitionStatsFile)
	}()

	partitionStatsOld := &storage.PartitionStatsSnapshot{
		SegmentStats: make(map[int64]storage.SegmentStats),
		Version:      theTask.GetTaskProto().GetPlanID(),
	}

	// A pre-existing segment in the old partition stats, distinct from the two
	// L2 segments added below (1000, 1100); the merged result must list all
	// three (asserted as len == 3).
	segID := int64(999)
	partitionStatsOld.SegmentStats[segID] = storage.SegmentStats{
		FieldStats: []storage.FieldStats{
			{
				FieldID: 101,
			},
		},
		NumRows: 10000,
	}

	partitionStatsBytes, err := storage.SerializePartitionStatsSnapshot(partitionStatsOld)
	s.NoError(err)

	err = cli.Write(context.Background(), partitionStatsFile, partitionStatsBytes)
	s.NoError(err)
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:                    1000,
			State:                 commonpb.SegmentState_Flushed,
			Level:                 datapb.SegmentLevel_L2,
			PartitionStatsVersion: 10000,
		},
	})
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:                    1100,
			State:                 commonpb.SegmentState_Flushed,
			Level:                 datapb.SegmentLevel_L2,
			PartitionStatsVersion: 10000,
		},
	})

	err = theTask.completeTask()
	s.NoError(err)
	partitionStatsNew := s.dm.partitionStatsMeta.GetPartitionStats(theTask.GetTaskProto().GetCollectionID(), theTask.GetTaskProto().GetPartitionID(), theTask.GetTaskProto().GetChannel(), theTask.GetTaskProto().GetPlanID())
	s.Equal(3, len(partitionStatsNew.SegmentIDs))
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

		partitionStatsFile := path.Join(Params.MinioCfg.RootPath.GetValue(), common.PartitionStatsPath,
			metautil.JoinIDPath(task.GetTaskProto().GetCollectionID(), task.GetTaskProto().GetPartitionID()), task.plan.GetChannel(),
			strconv.FormatInt(task.GetTaskProto().GetPlanID(), 10))

		chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
		cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())
		s.NoError(err)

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

		partitionStatsFile := path.Join(Params.MinioCfg.RootPath.GetValue(), common.PartitionStatsPath,
			metautil.JoinIDPath(task.GetTaskProto().GetCollectionID(), task.GetTaskProto().GetPartitionID()), task.plan.GetChannel(),
			strconv.FormatInt(task.GetTaskProto().GetPlanID(), 10))

		chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
		cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())
		s.NoError(err)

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
		failing := catalogmocks.NewDataCoordCatalog(s.T())
		calls := 0
		failing.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, t *datapb.CompactionTask) error {
				calls++
				if calls == 1 {
					return merr.WrapErrIoFailed("etcd", errors.New("transient unavailability"))
				}
				return realCatalog.SaveCompactionTask(ctx, t)
			})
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
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything).RunAndReturn(
			func(nodeID int64, plan *datapb.CompactionPlan, collectionID int64) error {
				seq = append(seq, "create")
				return nil
			})

		s.NoError(task.doCompact(9, cluster))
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
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything).Return(nil)

		s.NoError(task.doCompact(9, cluster))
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
		cluster.EXPECT().CreateCompaction(int64(7), mock.Anything, mock.Anything).
			Return(merr.WrapErrCompactionPlanConflict("duplicated plan")).Once()
		s.Error(task.doCompact(7, cluster))
		s.Equal(datapb.CompactionTaskState_pipelining, task.GetTaskProto().GetState())
		s.Equal(int64(7), task.GetTaskProto().GetNodeID())

		// Attempt 2: because the node was kept, the drop runs again; this time
		// it succeeds and so does the resubmission.
		cluster.EXPECT().DropCompaction(int64(7), int64(1)).Return(nil).Once()
		cluster.EXPECT().CreateCompaction(int64(7), mock.Anything, mock.Anything).Return(nil).Once()
		s.NoError(task.doCompact(7, cluster))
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
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything).Return(nil).Once()
		s.NoError(task.doCompact(9, cluster))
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
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything).Return(nil)
		s.NoError(task.doCompact(9, cluster))
	})
}

// ============================================================================
// UPSTREAM-MERGE GUARDS for the custom clustering compaction + tail mode feature.
//
// WHY THESE EXIST
// ---------------
// Our fork carries a custom "tail mode" (partial) clustering compaction on top of
// upstream Milvus. Every time we merge from upstream milvus-io/milvus, the merge
// tends to silently revert or drop pieces of this feature (dropped proto fields,
// deleted branches, reverted helpers). A green happy-path build is NOT enough to
// catch that: upstream's own clustering tests still pass while our tail-mode
// customization is quietly gone.
//
// Two layers:
//   1. COMPILE-TIME GUARD (TestGuard_TailMode_CompileSurface): references every
//      custom symbol/field/enum/method by name. If a merge deletes any of them,
//      the datacoord test build fails immediately and loudly.
//   2. BEHAVIORAL GUARDS (Test_Guard_* methods on ClusteringCompactionTaskSuite):
//      exercise the real tail-mode AND full-mode decision points so a silent
//      *logic* revert (branch deleted but symbol kept) fails an assertion.
//
// IF A GUARD FAILS TO COMPILE OR FAILS AFTER AN UPSTREAM MERGE: the merge dropped/
// reverted part of the clustering (tail/full) feature. Re-apply the missing piece.
// Do NOT "fix" a guard by deleting the assertion.
// ============================================================================

// TestGuard_TailMode_CompileSurface forces the compiler to resolve every custom
// symbol of the clustering tail-mode feature. Deleting any referenced identifier
// in an upstream merge breaks the datacoord test build.
func TestGuard_TailMode_TaskInternalSurface(t *testing.T) {
	// --- proto enum: the two clustering compaction modes must exist. ---
	// A merge that drops the `ClusteringCompactionMode` enum or the `tail` value
	// (i.e. regenerated data_coord.pb.go from upstream proto) breaks here.
	var full datapb.ClusteringCompactionMode = datapb.ClusteringCompactionMode_full //nolint:staticcheck // explicit type is the merge-regression guard
	var tail datapb.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail //nolint:staticcheck // explicit type is the merge-regression guard
	assert.NotEqual(t, full, tail, "ClusteringCompactionMode_full and _tail must be distinct enum values")

	// --- proto fields on CompactionTask that drive tail mode. ---
	taskProto := &datapb.CompactionTask{
		Type:                     datapb.CompactionType_ClusteringCompaction,
		ClusteringCompactionMode: datapb.ClusteringCompactionMode_tail,
	}
	assert.Equal(t, datapb.ClusteringCompactionMode_tail, taskProto.GetClusteringCompactionMode(),
		"CompactionTask.ClusteringCompactionMode (getter) must survive merges")

	// --- proto fields on CompactionPlan that carry tail info to the DataNode. ---
	plan := &datapb.CompactionPlan{
		ClusteringCompactionMode:  datapb.ClusteringCompactionMode_tail,
		PreviousCompactionVersion: 42,
	}
	assert.Equal(t, datapb.ClusteringCompactionMode_tail, plan.GetClusteringCompactionMode(),
		"CompactionPlan.ClusteringCompactionMode must survive merges")
	assert.Equal(t, int64(42), plan.GetPreviousCompactionVersion(),
		"CompactionPlan.PreviousCompactionVersion must survive merges")

	// --- proto field on CompactionPlanResult: ignored (unmodified) tail segments. ---
	result := &datapb.CompactionPlanResult{
		IgnoredInputSegments: []int64{101},
	}
	assert.Equal(t, []int64{101}, result.GetIgnoredInputSegments(),
		"CompactionPlanResult.IgnoredInputSegments must survive merges")

	// --- proto fields on SegmentInfo used by tail mode: IsTail, IsSink. ---
	seg := &datapb.SegmentInfo{IsTail: true, IsSink: true}
	assert.True(t, seg.GetIsTail(), "SegmentInfo.IsTail getter must survive merges")
	assert.True(t, seg.GetIsSink(), "SegmentInfo.IsSink getter must survive merges")

	// Note: the policy.ClusteringSegmentsView.Mode field and the
	// policy.TriggerClusteringCompactionPolicy helper live in the
	// compaction/policy package, which this (task) package cannot import without
	// an import cycle (policy imports task). Their compile-surface guard lives in
	// the datacoord-package guard (internal/datacoord/compaction_task_clustering_guard_test.go),
	// which can reference policy.* and task.* without a cycle.

	// --- custom methods on ClusteringCompactionTask that implement tail behavior. ---
	// Method expressions force these to exist on the concrete type. These are
	// unexported, so only this (task) package can guard them.
	var _ func(*ClusteringCompactionTask) ([]int64, error) = (*ClusteringCompactionTask).mergePartitionStats                   //nolint:staticcheck // explicit type is the merge-regression guard
	var _ func(*ClusteringCompactionTask) error = (*ClusteringCompactionTask).completeTask                                     //nolint:staticcheck // explicit type is the merge-regression guard
	var _ func(*ClusteringCompactionTask) error = (*ClusteringCompactionTask).doAnalyze                                        //nolint:staticcheck // explicit type is the merge-regression guard
	var _ func(*ClusteringCompactionTask) error = (*ClusteringCompactionTask).doClean                                          //nolint:staticcheck // explicit type is the merge-regression guard
	var _ func(*ClusteringCompactionTask) (*datapb.CompactionPlan, error) = (*ClusteringCompactionTask).BuildCompactionRequest //nolint:staticcheck // explicit type is the merge-regression guard
}

// Test_Guard_BuildRequest_TailSkipsAnalyzeSegments guards that BuildCompactionRequest
// EXCLUDES tail segments from AnalyzeSegmentIds in tail mode, but INCLUDES every
// input segment in full mode. Core "don't re-analyze already-clustered tail data".
func (s *ClusteringCompactionTaskSuite) Test_Guard_BuildRequest_TailSkipsAnalyzeSegments() {
	s.Run("tail mode excludes tail segment from analyze list", func() {
		// seg 101 is a tail segment (already clustered), seg 102 is new data.
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 101, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsTail: true,
		}})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 102, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}})

		task := s.generateBasicTask(false)
		taskProto := task.GetTaskProto()
		taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail
		task.taskProto.Store(taskProto)

		plan, err := task.BuildCompactionRequest()
		s.NoError(err)
		s.Equal(datapb.ClusteringCompactionMode_tail, plan.GetClusteringCompactionMode())
		// Tail segment 101 MUST NOT be analyzed; 102 (new) MUST be analyzed.
		s.NotContains(plan.GetAnalyzeSegmentIds(), int64(101),
			"tail mode must NOT re-analyze already-clustered tail segments")
		s.Contains(plan.GetAnalyzeSegmentIds(), int64(102),
			"tail mode must analyze newly-appended segments")
	})

	s.Run("full mode analyzes all input segments including tail-flagged ones", func() {
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 101, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsTail: true,
		}})
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 102, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}})

		task := s.generateBasicTask(false)
		taskProto := task.GetTaskProto()
		taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_full
		task.taskProto.Store(taskProto)

		plan, err := task.BuildCompactionRequest()
		s.NoError(err)
		s.Equal(datapb.ClusteringCompactionMode_full, plan.GetClusteringCompactionMode())
		// In full mode every input segment is analyzed, even IsTail ones.
		s.Contains(plan.GetAnalyzeSegmentIds(), int64(101),
			"full mode must analyze every input segment, including tail-flagged")
		s.Contains(plan.GetAnalyzeSegmentIds(), int64(102))
	})
}

// Test_Guard_QueryTaskOnWorker_TailRemovesIgnoredInputs guards that on a completed
// tail compaction, QueryTaskOnWorker strips the IgnoredInputSegments (unmodified
// tail segments) out of InputSegments and releases them from the compacting set.
func (s *ClusteringCompactionTaskSuite) Test_Guard_QueryTaskOnWorker_TailRemovesIgnoredInputs() {
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 101, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		IsTail: true, PartitionStatsVersion: 10000,
	}})
	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 102, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		PartitionStatsVersion: 10000,
	}})

	task := s.generateBasicTask(true) // vector clustering key
	taskProto := task.GetTaskProto()
	taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail
	task.taskProto.Store(taskProto)
	task.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_executing))

	cluster := session.NewMockCluster(s.T())
	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(&datapb.CompactionPlanResult{
		State: datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{
			{SegmentID: 1000},
		},
		// Segment 101 was a tail segment that was NOT re-clustered this round.
		IgnoredInputSegments: []int64{101},
	}, nil).Once()

	task.QueryTaskOnWorker(cluster)

	// The task advances to the stats step on a successful completion.
	s.Equal(datapb.CompactionTaskState_statistic, task.GetTaskProto().GetState())
	// The ignored tail segment 101 MUST have been removed from InputSegments.
	s.NotContains(task.GetTaskProto().GetInputSegments(), int64(101),
		"tail mode must drop ignored (unmodified) tail segments from InputSegments")
}

// Test_Guard_DoClean_TailDoesNotDropPartitionStats guards that doClean does NOT
// reclaim partition stats in TAIL mode. A tail compaction shares the full
// compaction's partition-stats version, so dropping stats on tail-task clean
// would corrupt the full compaction's stats.
func (s *ClusteringCompactionTaskSuite) Test_Guard_DoClean_TailDoesNotDropPartitionStats() {
	// Fail the test if CleanPartitionStatsInfo is ever called for a tail task.
	cleanCalled := false
	mockMeta := NewMockCompactionMeta(s.T())
	// CleanPartitionStatsInfo moved from CompactionMeta to PartitionStatsCleaner,
	// so the guard expectation lives on a mock cleaner assigned to the task below.
	mockCleaner := partitionstats.NewMockPartitionStatsCleaner(s.T())
	mockCleaner.EXPECT().CleanPartitionStatsInfo(mock.Anything, mock.Anything).
		Run(func(_ context.Context, _ *datapb.PartitionStatsInfo) { cleanCalled = true }).
		Return(nil).Maybe()
	// Tail-mode doClean (non-completed branch) updates segment infos and saves the task.
	mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Maybe()
	mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(
		&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 101, State: commonpb.SegmentState_Flushed}}).Maybe()

	task := s.generateBasicTask(false)
	task.meta = mockMeta
	task.partitionStatsCleaner = mockCleaner
	taskProto := task.GetTaskProto()
	taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail
	// Non-completed state so doClean exercises the "reclaim" branch that contains
	// the mode guard around partition-stats cleanup.
	taskProto.State = datapb.CompactionTaskState_failed
	taskProto.TmpSegments = []int64{}
	taskProto.ResultSegments = []int64{}
	task.taskProto.Store(taskProto)

	err := task.doClean()
	s.NoError(err)
	s.False(cleanCalled,
		"tail-mode clean MUST NOT drop partition stats (they belong to the full compaction)")
}

// Test_Guard_FullMode_CompleteTaskPersistsPartitionStats guards the regular full
// clustering compaction flow: completeTask must persist partition stats under the
// plan version (SavePartitionStatsAndVersion) and bump the current version pointer.
// Deterministic: full mode persists through the in-memory catalog (local storage)
// and never touches the remote object store that the tail-mode merge path uses.
func (s *ClusteringCompactionTaskSuite) Test_Guard_FullMode_CompleteTaskPersistsPartitionStats() {
	paramtable.Get().Save(Params.CommonCfg.StorageType.Key, "local")
	defer paramtable.Get().Reset(Params.CommonCfg.StorageType.Key)

	task := s.generateBasicTask(false)
	// Default mode is full (ClusteringCompactionMode_full == 0).
	s.Equal(datapb.ClusteringCompactionMode_full, task.GetTaskProto().GetClusteringCompactionMode())

	err := task.completeTask()
	s.NoError(err)

	// Partition stats must now be published under the plan version.
	ps := s.dm.partitionStatsMeta.GetPartitionStats(
		task.GetTaskProto().GetCollectionID(),
		task.GetTaskProto().GetPartitionID(),
		task.GetTaskProto().GetChannel(),
		task.GetTaskProto().GetPlanID())
	s.NotNil(ps, "full completeTask must persist partition stats under the plan version")
	s.True(ps.GetCommitTime() > 0, "published partition stats must carry a commit time")
	// Full mode publishes exactly its result segments.
	s.ElementsMatch(task.GetTaskProto().GetResultSegments(), ps.GetSegmentIDs(),
		"full compaction must publish its result segments in the partition stats")

	// Task reaches terminal completed state.
	s.Equal(datapb.CompactionTaskState_completed, task.GetTaskProto().GetState())
}

// Test_Guard_FullMode_DoCleanDropsPartitionStats guards that a FULL compaction's
// doClean MUST reclaim its partition stats (CleanPartitionStatsInfo), because a
// full compaction owns them. Exact counterpart of the tail doClean guard; together
// they pin both halves of the mode-dependent cleanup branch.
func (s *ClusteringCompactionTaskSuite) Test_Guard_FullMode_DoCleanDropsPartitionStats() {
	cleanCalled := false
	mockMeta := NewMockCompactionMeta(s.T())
	// CleanPartitionStatsInfo lives on PartitionStatsCleaner now (see tail-mode guard).
	mockCleaner := partitionstats.NewMockPartitionStatsCleaner(s.T())
	mockCleaner.EXPECT().CleanPartitionStatsInfo(mock.Anything, mock.Anything).
		Run(func(_ context.Context, _ *datapb.PartitionStatsInfo) { cleanCalled = true }).
		Return(nil).Maybe()
	mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Maybe()
	mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(
		&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 101, State: commonpb.SegmentState_Flushed}}).Maybe()

	task := s.generateBasicTask(false)
	task.meta = mockMeta
	task.partitionStatsCleaner = mockCleaner
	taskProto := task.GetTaskProto()
	taskProto.ClusteringCompactionMode = datapb.ClusteringCompactionMode_full
	// Non-completed state so doClean exercises the "reclaim" branch that holds the
	// mode guard around partition-stats cleanup.
	taskProto.State = datapb.CompactionTaskState_failed
	taskProto.TmpSegments = []int64{}
	taskProto.ResultSegments = []int64{}
	task.taskProto.Store(taskProto)

	err := task.doClean()
	s.NoError(err)
	s.True(cleanCalled,
		"full-mode clean MUST drop its own partition stats (CleanPartitionStatsInfo)")
}

// Test_Guard_FullMode_ProcessTerminalContract guards the regular flow's terminal
// contract: Process() returns true only for terminal states.
func (s *ClusteringCompactionTaskSuite) Test_Guard_FullMode_ProcessTerminalContract() {
	cases := []struct {
		state    datapb.CompactionTaskState
		terminal bool
	}{
		{datapb.CompactionTaskState_pipelining, false},
		{datapb.CompactionTaskState_executing, false},
		{datapb.CompactionTaskState_completed, true},
		{datapb.CompactionTaskState_failed, true},
		{datapb.CompactionTaskState_timeout, true},
	}
	for _, c := range cases {
		task := s.generateBasicTask(false)
		task.UpdateAndSaveTaskMeta(SetState(c.state))
		s.Equal(c.terminal, task.Process(),
			"Process() terminal contract broken for state %s", c.state.String())
	}
}

// Test_Guard_LogIDOverflow_FailsPermanently guards the clustering log-ID
// pre-allocation overflow path end-to-end: when the estimated log-ID count
// exceeds the allocator's single-batch uint32 cap, BuildCompactionRequest must
// return a NON-retryable merr.ErrParameterInvalid, and CreateTaskOnWorker must
// NOT mask it as the retryable ErrClusteringCompactionSubmitTaskFail (code
// 2307) — otherwise the task retries the unsatisfiable allocation forever
// (the reported bug). The task must land in the terminal `failed` state.
func (s *ClusteringCompactionTaskSuite) Test_Guard_LogIDOverflow_FailsPermanently() {
	// Two input segments, each reporting an enormous insert-binlog count so the
	// ratio estimate (inputBinlogNum * estOut/inputSeg * cushion) blows past the
	// uint32 cap. estOut is forced >= inputSegments (ratio >= 1) via totalRows /
	// preferSegmentRows so the ratio cannot shrink the count below the cap.
	for _, segID := range []int64{101, 102} {
		s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:           segID,
			CollectionID: 1,
			PartitionID:  10,
			State:        commonpb.SegmentState_Flushed,
			Level:        datapb.SegmentLevel_L1,
			Stats:        &datapb.Statistics{InsertBinlogCount: 2_000_000_000},
		}})
	}

	task := s.generateBasicTask(false)
	taskProto := task.GetTaskProto()
	taskProto.TotalRows = 10
	taskProto.PreferSegmentRows = 1 // estOutputSegments = 10 >= inputSegments(2)
	task.taskProto.Store(taskProto)
	// Allow retries so the assertion actually discriminates the masking fix:
	// if the overflow error were (wrongly) wrapped as the retryable 2307 code,
	// retryOnError would increment RetryTimes and keep the task alive instead of
	// failing it. With the fix (non-retryable ErrParameterInvalid preserved) the
	// task must fail immediately despite retries being available.
	task.maxRetryTimes = 5

	// 1) BuildCompactionRequest surfaces the overflow as a non-retryable error.
	_, err := task.BuildCompactionRequest()
	s.Error(err)
	s.True(errors.Is(err, merr.ErrParameterInvalid),
		"overflow must surface as ErrParameterInvalid, got %v", err)
	s.False(merr.IsRetryableErr(err), "overflow error must be non-retryable")

	// 2) End-to-end through CreateTaskOnWorker: the task must fail PERMANENTLY,
	// not retry, even though maxRetryTimes > 0.
	cluster := session.NewMockCluster(s.T())
	task.CreateTaskOnWorker(1, cluster)

	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState(),
		"overflow must drive the task to terminal failed state (not retried via masked 2307)")
	s.EqualValues(0, task.GetTaskProto().GetRetryTimes(),
		"non-retryable overflow must not consume retries")
	// CreateCompaction must never be reached (BuildCompactionRequest failed first);
	// the MockCluster has no CreateCompaction expectation, so a stray call would
	// fail the test.
}
