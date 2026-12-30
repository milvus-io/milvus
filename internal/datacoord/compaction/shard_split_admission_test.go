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
	"path"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestShardSplitInspectorEnforcesLifecycleCompactionGuardAndL0SwitchCut(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cli, _ := kvfactory.GetEtcdAndPath()
	root := path.Join("unittest/split-inspector", funcutil.RandomString(16))
	store := etcdkv.NewEtcdKV(cli, root)
	t.Cleanup(func() {
		require.NoError(t, store.RemoveWithPrefix(context.Background(), ""))
	})
	catalog := dckv.NewCatalog(store, root)
	m := meta.NewEmptyTestMeta()
	m.Ctx, m.Catalog = ctx, catalog
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(100), nil).Times(2)
	inspector := NewCompactionInspector(m, taskMeta, nil, nil, nil, nil, nil, alloc, nil, nil, nil, nil)

	// Ordinary MixCompaction and automatic SortCompaction are blocked on source S
	// during Compacting/Prewarming, while pre-switch ImportV2 SortCompaction on an
	// IsImporting segment is admitted.
	prewarm := &datapb.ShardSplitTaskInfo{
		TaskId:          19,
		CollectionId:    31,
		SourceVchannel:  "p0_31v0",
		TargetVchannels: []string{"p1_31v1", "p2_31v2"},
		State:           datapb.ShardSplitTaskState_ShardSplitPrewarming,
	}
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, prewarm))
	for _, id := range []int64{11, 12} {
		m.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: prewarm.CollectionId, PartitionID: 5, InsertChannel: prewarm.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0}))
	}
	m.Segments.SetSegment(13, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 13, CollectionID: prewarm.CollectionId, PartitionID: 5, InsertChannel: prewarm.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1}))
	for _, id := range []int64{14, 15} {
		m.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: prewarm.CollectionId, PartitionID: 5, InsertChannel: prewarm.SourceVchannel, SplitTargetVchannel: "p1_31v1", IsImporting: true, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1}))
	}
	mixJob := &datapb.CompactionTask{
		PlanID: 99, TriggerID: 1, CollectionID: prewarm.CollectionId, PartitionID: 5,
		Channel: prewarm.SourceVchannel, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{11},
	}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, mixJob), merr.ErrCompactionPlanConflict)
	ordinarySort := &datapb.CompactionTask{
		PlanID: 98, TriggerID: 1, CollectionID: prewarm.CollectionId, PartitionID: 5,
		Channel: prewarm.SourceVchannel, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{13},
	}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, ordinarySort), merr.ErrCompactionPlanConflict)
	importSort := &datapb.CompactionTask{
		PlanID: 97, TriggerID: 1, CollectionID: prewarm.CollectionId, PartitionID: 5,
		Channel: prewarm.SourceVchannel, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{14},
	}
	require.NoError(t, inspector.EnqueueCompactionWithContext(ctx, importSort))

	// Transition to Draining with SwitchTimeTick = 70: split-tagged L0 matching switch tick succeeds,
	// while post-switch IsImporting SortCompaction on source S is rejected.
	draining := proto.CloneOf(prewarm)
	draining.State, draining.SwitchTimeTick = datapb.ShardSplitTaskState_ShardSplitDraining, 70
	require.NoError(t, m.SaveShardSplitTask(ctx, prewarm, draining))
	postSwitchImportSort := &datapb.CompactionTask{
		PlanID: 96, TriggerID: 1, CollectionID: draining.CollectionId, PartitionID: 5,
		Channel: draining.SourceVchannel, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{15},
	}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, postSwitchImportSort), merr.ErrCompactionPlanConflict)

	job := &datapb.CompactionTask{
		PlanID: 100, TriggerID: 1, CollectionID: draining.CollectionId, PartitionID: 5,
		Channel: draining.SourceVchannel, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{11},
		Pos: &msgpb.MsgPosition{ChannelName: draining.SourceVchannel, Timestamp: 70},
		SplitRouting: &datapb.HashSplitRouting{TaskId: draining.GetTaskId(), SourceVchannel: draining.GetSourceVchannel()},
		SplitSwitchTimeTick: 70,
	}
	require.NoError(t, inspector.EnqueueCompactionWithContext(ctx, job))

	// Ordinary L0 on target T1 is also deferred during Draining so post-switch
	// deletes cannot drop before inherited source segments switch InsertChannel.
	m.Segments.SetSegment(16, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 16, CollectionID: draining.CollectionId, PartitionID: 5, InsertChannel: "p1_31v1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0}))
	targetL0 := &datapb.CompactionTask{
		PlanID: 102, TriggerID: 1, CollectionID: draining.CollectionId, PartitionID: 5,
		Channel: "p1_31v1", Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{16},
		Pos: &msgpb.MsgPosition{ChannelName: "p1_31v1", Timestamp: 90},
	}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, targetL0), merr.ErrCompactionPlanConflict)

	// Stale switch tick, untagged L0, MixCompaction, and HashSplitCompaction are rejected during Draining.
	late := proto.CloneOf(job)
	late.PlanID, late.InputSegments, late.SplitSwitchTimeTick = 101, []int64{12}, 69
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	late.SplitRouting, late.SplitSwitchTimeTick = nil, 0
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	late.Type = datapb.CompactionType_MixCompaction
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	late.Type, late.SplitRouting = datapb.CompactionType_HashSplitCompaction, &datapb.HashSplitRouting{TaskId: draining.GetTaskId(), SourceVchannel: draining.GetSourceVchannel()}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	require.NoError(t, m.BeginDroppedShardSplit(ctx, draining.CollectionId))
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)

	persisted, err := metastore.ListValues[*datapb.CompactionTask](ctx, catalog, metastore.CompactionTaskType, nil)
	require.NoError(t, err)
	require.Len(t, persisted, 2)
	byPlan := make(map[int64]*datapb.CompactionTask, len(persisted))
	for _, item := range persisted {
		byPlan[item.GetPlanID()] = item
	}
	require.Contains(t, byPlan, int64(97))
	require.Contains(t, byPlan, int64(100))
	require.EqualValues(t, 70, byPlan[100].GetPos().GetTimestamp())
	require.False(t, m.Segments.GetSegment(12).IsCompacting)
	require.False(t, m.Segments.GetSegment(13).IsCompacting)
	require.False(t, m.Segments.GetSegment(15).IsCompacting)
}
