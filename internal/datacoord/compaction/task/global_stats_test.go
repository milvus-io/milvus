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
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestGlobalStatsBackfillReleasesInputOnlyAfterCleanup(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Once()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(merr.ErrServiceUnavailable).Once()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Once()
	task := NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 9, TriggerID: 9, CollectionID: 10, InputSegments: []int64{101},
		Type: datapb.CompactionType_UpdateGlobalStatsCompaction, State: datapb.CompactionTaskState_meta_saved,
	}, nil, mt, NewCompactionTaskMetaOverCatalog(catalog), nil)
	require.True(t, task.Process())
	require.True(t, task.Process())
	require.False(t, task.Clean())
	mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{101}, false).Once()
	require.True(t, task.Clean())
}

func TestGlobalStatsTaskRetainsUncertainAssignment(t *testing.T) {
	paramtable.Init()
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil)
	tasks := NewCompactionTaskMetaOverCatalog(catalog)
	task := NewGlobalStatsTask(t.Context(), &datapb.CompactionTask{PlanID: 9, TriggerID: 9, CollectionID: 10, Type: datapb.CompactionType_GlobalStatsCompaction, State: datapb.CompactionTaskState_pipelining}, nil, tasks)
	require.Equal(t, taskresource.MixCompaction(0, 0, 0, nil, false), task.GetTaskResource())
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreateCompaction(int64(42), mock.Anything, int64(10), mock.Anything).RunAndReturn(func(_ int64, _ *datapb.CompactionPlan, _ int64, _ taskcommon.Resource) error {
		require.EqualValues(t, 42, task.record.Load().GetNodeID())
		require.Equal(t, datapb.CompactionTaskState_executing, task.record.Load().GetState())
		return merr.WrapErrServiceUnavailableMsg("lost create acknowledgement")
	}).Once()
	task.CreateTaskOnWorker(42, cluster, taskcommon.Resource{})
	cluster.EXPECT().QueryCompaction(int64(42), mock.Anything).Return(nil, merr.WrapErrServiceUnavailableMsg("temporary poll failure")).Once()
	task.QueryTaskOnWorker(cluster)
	require.EqualValues(t, 42, task.record.Load().GetNodeID())
	require.Equal(t, datapb.CompactionTaskState_executing, task.record.Load().GetState())
	cluster.EXPECT().QueryCompaction(int64(42), mock.Anything).Return(nil, merr.ErrCompactionResultNotFound).Once()
	task.QueryTaskOnWorker(cluster)
	// Without any published main a lost worker result requires a fresh file range.
	require.Equal(t, taskcommon.Failed, task.GetTaskState())
	require.Equal(t, datapb.CompactionTaskState_cleaned, task.record.Load().GetState())
}

type lostGlobalStatsUpdateAck struct{ metastore.GenericCatalog }

func (c lostGlobalStatsUpdateAck) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if err := c.GenericCatalog.Update(ctx, actions...); err != nil {
		return err
	}
	return context.DeadlineExceeded
}

func TestGlobalStatsTaskRetriesStateSave(t *testing.T) {
	paramtable.Init()
	for _, failedState := range []datapb.CompactionTaskState{datapb.CompactionTaskState_meta_saved, datapb.CompactionTaskState_cleaned} {
		t.Run(failedState.String(), func(t *testing.T) {
			ctx := t.Context()
			catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
			key := model.GlobalStatsKey{CollectionID: 10, VChannel: "channel", FieldID: 100, GlobalID: 1}
			info := &model.GlobalStatsInfo{
				Key: key, Format: "map", Version: 1,
				Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{11}}}}}},
			}
			require.NoError(t, catalog.Update(ctx, meta.GlobalStatsSnapshotActions(info)...))
			store := meta.NewMetaStoreWithCollections(catalog, 10)
			store.PutCollection(&meta.CollectionInfo{ID: 10, Partitions: []int64{20}})
			mt, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
			require.NoError(t, err)
			t.Cleanup(mt.CloseManifestCommitExecutor)
			taskCatalog := mocks.NewGenericCatalog(t)
			failed := false
			taskCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).RunAndReturn(func(_ context.Context, actions ...metastore.UpdateAction) error {
				task := actions[0].Entry.(*datapb.CompactionTask)
				if task.GetState() == failedState && !failed {
					failed = true
					return merr.WrapErrServiceUnavailableMsg("task state save failed")
				}
				return nil
			}).Times(3)
			plan := &datapb.GlobalStatsCompactionPlan{
				CollectionId: 10, FieldId: 100, GlobalId: 1, PreAllocatedFileIds: &datapb.IDRange{Begin: 21, End: 31},
				Partitions: []*datapb.GlobalStatsCompactionPartition{{PartitionId: 20, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{11}}}}},
			}
			tasks := NewCompactionTaskMetaOverCatalog(taskCatalog)
			task := NewGlobalStatsTask(t.Context(), &datapb.CompactionTask{
				PlanID: 9, TriggerID: 9, CollectionID: 10, Channel: "channel", NodeID: 42,
				Type: datapb.CompactionType_GlobalStatsCompaction, State: datapb.CompactionTaskState_executing, GlobalStatsCompaction: plan,
			}, mt, tasks)
			cluster := session.NewMockCluster(t)
			result := &datapb.CompactionPlanResult{PlanID: 9, State: datapb.CompactionTaskState_completed, GlobalStatsCompaction: &datapb.GlobalStatsCompactionResult{Main: 25, PartitionMains: map[int64]int64{20: 27}}}
			cluster.EXPECT().QueryCompaction(int64(42), mock.Anything).Return(result, nil).Once()
			tasks.SaveCompactionTaskMemory(task.record.Load())
			mt.Catalog = lostGlobalStatsUpdateAck{catalog}
			task.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_executing, task.record.Load().GetState())
			require.Equal(t, plan, tasks.ActiveGlobalStatsTasks()[key].GetGlobalStatsCompaction())
			mt.Catalog = catalog
			task.QueryTaskOnWorker(cluster)
			require.True(t, failed)
			heads, err := metastore.ListGlobalStats(ctx, catalog)
			require.NoError(t, err)
			require.Len(t, heads, 1)
			require.EqualValues(t, 2, heads[0].Version)
			require.EqualValues(t, 25, heads[0].Main, "publish worker output, not a predicted ID")
			require.EqualValues(t, 27, heads[0].Partitions[0].Main)
			if failedState == datapb.CompactionTaskState_meta_saved {
				require.Equal(t, datapb.CompactionTaskState_executing, task.record.Load().GetState())
				// The executing plan recovers its published output without a live worker.
				task = NewGlobalStatsTask(ctx, tasks.ActiveGlobalStatsTasks()[key], mt, tasks)
				task.QueryTaskOnWorker(cluster)
			} else {
				require.Equal(t, datapb.CompactionTaskState_meta_saved, task.record.Load().GetState())
				// Recovery from meta_saved finishes without polling or republishing.
				task = NewGlobalStatsTask(ctx, tasks.ActiveGlobalStatsTasks()[key], mt, tasks)
				require.Equal(t, taskcommon.InProgress, task.GetTaskState())
				task.QueryTaskOnWorker(cluster)
			}
			require.Equal(t, taskcommon.Finished, task.GetTaskState())
			require.Equal(t, datapb.CompactionTaskState_cleaned, task.record.Load().GetState())
			require.NotContains(t, tasks.ActiveGlobalStatsTasks(), key)
			after, err := metastore.ListGlobalStats(ctx, catalog)
			require.NoError(t, err)
			require.Equal(t, heads, after, "task retries must not republish Global resources")
		})
	}
}
