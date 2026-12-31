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

package compaction

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGlobalStatsBackfillTrigger(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := meta.NewMetaStoreWithCollections(catalog, 10)
	const channel = "coll-10_v0"
	store.PutCollection(&meta.CollectionInfo{ID: 10, Partitions: []int64{20}, VChannelNames: []string{channel}, Schema: meta.GlobalStatsTestSchema(100, 101)})
	gate := &paramtable.Get().DataCoordCfg.EnableGlobalStats
	prev := gate.SwapTempValue("true")
	t.Cleanup(func() { gate.SwapTempValue(prev) })
	mt, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 500, CollectionID: 10, PartitionID: 20, InsertChannel: channel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 3})))
	sn := mock_metastore.NewMockStreamingNodeCataLog(t)
	mt.StreamingNodeCatalog = sn
	// Pending imports delay Complete but must not prevent backfill.
	mt.PendingImportChannels = func(context.Context) typeutil.Set[string] { return typeutil.NewSet(channel) }
	sn.EXPECT().GetVChannelBase(mock.Anything, mock.Anything, channel).Return(&streamingpb.VChannelMeta{
		GlobalStatsStarts: []*streamingpb.GlobalStatsStart{
			{FieldId: 100, Format: "map", StartTimeTick: 5},
			{FieldId: 101, Format: "map", StartTimeTick: 5},
		},
		TransformMaterializedTimeTick: 6,
	}, nil)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(900, nil).Once()
	inspector := NewMockCompactionInspector(t)
	inspector.EXPECT().isFull().Return(true).Once()
	inspector.EXPECT().isFull().Return(false)
	inspector.EXPECT().EnqueueCompaction(mock.MatchedBy(func(task *datapb.CompactionTask) bool {
		return task.GetType() == datapb.CompactionType_UpdateGlobalStatsCompaction && task.GetPlanID() == 900 && slices.Equal(task.GetInputSegments(), []int64{500}) && task.GetPreAllocatedSegmentIDs() == nil
	})).Return(nil).Once()
	m := &CompactionTriggerManager{meta: mt, allocator: alloc, inspector: inspector}
	m.triggerGlobalStatsBackfill(ctx)
	m.triggerGlobalStatsBackfill(ctx)
}

func TestGlobalStatsTaskSkippedByCompactionRecovery(t *testing.T) {
	ctx := t.Context()
	tasks, err := ctask.NewCompactionTaskMeta(ctx, datacoord.NewCatalog(meta.NewMetaMemoryKV(), ""))
	require.NoError(t, err)
	key := model.GlobalStatsKey{CollectionID: 10, VChannel: "channel", FieldID: 100, GlobalID: 1}
	record := &datapb.CompactionTask{
		PlanID: 9, TriggerID: 9, CollectionID: key.CollectionID, Channel: key.VChannel,
		Type: datapb.CompactionType_GlobalStatsCompaction, State: datapb.CompactionTaskState_pipelining,
		GlobalStatsCompaction: &datapb.GlobalStatsCompactionPlan{FieldId: key.FieldID, GlobalId: key.GlobalID},
	}
	require.NoError(t, tasks.SaveCompactionTask(ctx, record))
	inspector := &Inspector{compactionTaskMeta: tasks}
	require.NoError(t, inspector.LoadMeta())
	inspector.stopWg.Wait()
	require.Equal(t, record, tasks.ActiveGlobalStatsTasks()[key])
}

func TestGlobalStatsDiffDoesNotRetainTask(t *testing.T) {
	paramtable.Init()
	for _, recoveryCleanup := range []bool{false, true} {
		name := "cleaned task GC"
		if recoveryCleanup {
			name = "failed recovery cleanup"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			kv := meta.NewMetaMemoryKV()
			catalog := datacoord.NewCatalog(kv, "")
			info := &model.GlobalStatsInfo{
				Key:    model.GlobalStatsKey{CollectionID: 10, VChannel: "channel", FieldID: 100, GlobalID: 1},
				Format: "map", Version: 1,
				Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {9: {FileIDs: []int64{90, 91}}}}}},
			}
			require.NoError(t, catalog.Update(ctx, meta.GlobalStatsSnapshotActions(info)...))
			store := meta.NewMetaStoreWithCollections(catalog, 10)
			store.PutCollection(&meta.CollectionInfo{ID: 10, Partitions: []int64{20, 21}})
			mt, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
			require.NoError(t, err)
			t.Cleanup(mt.CloseManifestCommitExecutor)
			mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20}})
			tasks, err := ctask.NewCompactionTaskMeta(ctx, catalog)
			require.NoError(t, err)
			owner := &datapb.CompactionTask{
				PlanID: 9, TriggerID: 7, CollectionID: 10, PartitionID: 20, Channel: "channel",
				Type: datapb.CompactionType_MixCompaction, State: datapb.CompactionTaskState_cleaned,
				TerminalState: datapb.CompactionTaskState_failed, EndTime: 1,
			}
			if recoveryCleanup {
				owner.State = datapb.CompactionTaskState_executing
				owner.TerminalState = datapb.CompactionTaskState_unknown
			}
			require.NoError(t, tasks.SaveCompactionTask(ctx, owner))
			inspector := &Inspector{meta: mt, compactionTaskMeta: tasks}
			if recoveryCleanup {
				require.Nil(t, mt.SelectGlobalStatsCompactionInputs(info, 1, 0, tasks.GetCompactionTask))
				inspector.stopWg.Add(1)
				inspector.cleanupFailedCompactionTasks([]*datapb.CompactionTask{owner})
			} else {
				require.NotNil(t, mt.SelectGlobalStatsCompactionInputs(info, 1, 0, tasks.GetCompactionTask))
				inspector.cleanCompactionTaskMeta()
			}
			require.Nil(t, tasks.GetCompactionTask(owner.PlanID))
			reloaded, err := ctask.NewCompactionTaskMeta(ctx, catalog)
			require.NoError(t, err)
			require.Nil(t, reloaded.GetCompactionTask(owner.PlanID), "task removal must be durable despite the diff")
			heads, err := metastore.ListGlobalStats(ctx, catalog)
			require.NoError(t, err)
			require.Equal(t, []*model.GlobalStatsInfo{info}, heads, "task cleanup must not retract the contribution")
			selected := mt.SelectGlobalStatsCompactionInputs(heads[0], 1, 0, reloaded.GetCompactionTask)
			require.NotNil(t, selected)
			require.Equal(t, []int64{90, 91}, selected.Partitions[0].DiffFiles())
			_, applied, err := mt.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{
				Key: info.Key, OperationID: 100, OutputMain: 101,
				Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: slices.Collect(selected.Partitions[0].Diffs.Resources()), OutputMain: 102}},
			})
			require.NoError(t, err)
			require.True(t, applied)
			heads, err = metastore.ListGlobalStats(ctx, catalog)
			require.NoError(t, err)
			require.Len(t, heads, 1)
			require.EqualValues(t, 2, heads[0].Version)
			require.EqualValues(t, 101, heads[0].Main)
			require.Empty(t, heads[0].Partitions[0].Diffs)
		})
	}
}

func TestClusteringRejectsGlobalStats(t *testing.T) {
	ctx := t.Context()
	collection := &meta.CollectionInfo{ID: 10, Schema: &schemapb.CollectionSchema{
		Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25}},
	}}
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(10)).Return(collection, nil)
	clusteringPolicy := policy.NewClusteringCompactionPolicy(nil, nil, nil, nil, handler)
	// No Global head, clustering key, allocator or scheduler is needed to reject.
	views, id, err := clusteringPolicy.TriggerOneCollection(ctx, 10, false)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.Empty(t, views)
	require.Zero(t, id)
	manager := &CompactionTriggerManager{handler: handler, clusteringPolicy: clusteringPolicy}
	id, err = manager.ManualTrigger(ctx, &milvuspb.ManualCompactionRequest{CollectionID: 10, MajorCompaction: true})
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.Zero(t, id)
	require.Equal(t, merr.Code(merr.ErrServiceUnimplemented), merr.Status(err).GetCode())
	require.False(t, merr.Status(err).GetRetriable())
	// A queued view must recheck the schema before allocating IDs or creating a task.
	manager.SubmitClusteringViewToScheduler(ctx, &policy.ClusteringSegmentsView{
		Label: &view.CompactionGroupLabel{CollectionID: 10},
	})
	// New admission rejects BM25. Recovery must still reconcile a pre-upgrade group.
	mt := ctask.NewMockCompactionMeta(t)
	inspector := &Inspector{meta: mt}
	plan := &datapb.CompactionTask{
		Type: datapb.CompactionType_ClusteringCompaction, Schema: collection.Schema,
		PlanID: 10, InputSegments: []int64{1}, State: datapb.CompactionTaskState_executing,
	}
	task, err := inspector.admitCompactionTask(plan)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.Nil(t, task)
	mt.EXPECT().GetCompactionChangeGroup(plan).Return(&model.SegmentChangeGroup{GroupID: 10, NewSegmentIDs: []int64{2}}, nil).Once()
	mt.EXPECT().SetSegmentsCompacting(mock.Anything, plan.InputSegments, true).Once()
	task, err = inspector.recoverCompactionTask(plan)
	require.NoError(t, err)
	require.Equal(t, datapb.CompactionTaskState_indexing, task.GetTaskProto().GetState())
	require.Equal(t, []int64{2}, task.GetTaskProto().GetResultSegments())
}
