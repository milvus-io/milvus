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
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestShardSplitInspectorPersistsOnlyTheCurrentL0Receipt(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cli, _ := kvfactory.GetEtcdAndPath()
	root := path.Join("unittest/split-inspector", funcutil.RandomString(16))
	store := etcdkv.NewEtcdKV(cli, root)
	t.Cleanup(func() {
		require.NoError(t, store.RemoveWithPrefix(context.Background(), ""))
	})
	catalog := dckv.NewCatalog(store, "", root)
	m := meta.NewEmptyTestMeta()
	m.Ctx, m.Catalog = ctx, catalog
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(100), nil).Once()
	inspector := NewCompactionInspector(m, taskMeta, nil, nil, nil, nil, nil, alloc, nil, nil, nil, nil)
	task := &datapb.ShardSplitTaskInfo{TaskId: 19, CollectionId: 31, SourceVchannel: "p0_31v0", TargetVchannels: []string{"p1_31v1", "p2_31v2"}, State: datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, PreflushCount: 1, PreflushTimeTick: 40}
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, task))
	for _, id := range []int64{11, 12} {
		m.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: task.CollectionId, PartitionID: 5, InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0}))
	}
	job := &datapb.CompactionTask{
		PlanID: 100, TriggerID: 1, CollectionID: task.CollectionId, PartitionID: 5,
		Channel: task.SourceVchannel, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{11},
		Pos: &msgpb.MsgPosition{ChannelName: task.SourceVchannel, Timestamp: 40}, ShardSplit: metautil.HashSplitRoutingFromTask(task),
		SplitPreflushCount: task.PreflushCount, SplitPreflushTimeTick: task.PreflushTimeTick,
	}
	require.NoError(t, inspector.EnqueueCompactionWithContext(ctx, job))
	current := proto.CloneOf(task)
	current.PreflushCount, current.PreflushTimeTick = 2, 50
	require.NoError(t, m.SaveShardSplitTask(ctx, task, current))
	late := proto.CloneOf(job)
	late.PlanID, late.InputSegments = 101, []int64{12}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	fence := proto.CloneOf(current)
	fence.State, fence.FenceTimeTick = datapb.ShardSplitTaskState_ShardSplitFencing, 70
	require.NoError(t, m.SaveShardSplitTask(ctx, current, fence))
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	late.Type, late.ShardSplit = datapb.CompactionType_MixCompaction, nil
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	late.Type, late.ShardSplit = datapb.CompactionType_HashSplitCompaction, metautil.HashSplitRoutingFromTask(task)
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	require.NoError(t, m.BeginDroppedShardSplit(ctx, task.CollectionId))
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, late), merr.ErrCompactionPlanConflict)
	persisted, err := catalog.ListCompactionTask(ctx)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.EqualValues(t, 100, persisted[0].PlanID)
	require.EqualValues(t, 40, persisted[0].Pos.Timestamp)
	require.False(t, m.Segments.GetSegment(12).IsCompacting)
}
