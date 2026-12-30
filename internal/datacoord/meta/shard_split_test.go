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

package meta

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitMetaFixture(t *testing.T) (*Meta, *datapb.ShardSplitTaskInfo) {
	ctx := t.Context()
	m, err := newMetaWithEtcd(t, fmt.Sprintf("unittest/split-preparing/%d", time.Now().UnixNano()))
	require.NoError(t, err)
	cat := m.Catalog.(*catalogkv.Catalog)
	t.Cleanup(func() { require.NoError(t, cat.MetaKv.RemoveWithPrefix(context.Background(), "")) })
	tsk := &datapb.ShardSplitTaskInfo{
		CollectionId:    19,
		TaskId:          90,
		SourceVchannel:  "s",
		TargetVchannels: []string{"a", "b"},
		State:           datapb.ShardSplitTaskState_ShardSplitPreparing,
	}
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, tsk))
	return m, tsk
}

func TestShardSplitMetaLifecycleRecoveryAndErrors(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)

	// RecoverShardSplits restores active tasks and skips Done tasks.
	m.activeShardSplits.Delete(task.CollectionId)
	require.NoError(t, m.RecoverShardSplits(ctx))
	recovered, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.True(t, proto.Equal(task, recovered))

	all, err := m.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)

	// Preparing -> Compacting transition via TrySaveShardSplitTask (fresh + idempotent replay).
	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	changed, err := m.TrySaveShardSplitTask(ctx, task, compacting)
	require.NoError(t, err)
	require.True(t, changed)
	changedAgain, err := m.TrySaveShardSplitTask(ctx, task, compacting)
	require.NoError(t, err)
	require.False(t, changedAgain)

	// TryDropUnbroadcastShardSplit ignores nil and non-Preparing states.
	droppedNil, err := m.TryDropUnbroadcastShardSplit(ctx, nil)
	require.NoError(t, err)
	require.False(t, droppedNil)
	droppedCompacting, err := m.TryDropUnbroadcastShardSplit(ctx, compacting)
	require.NoError(t, err)
	require.False(t, droppedCompacting)

	// Compacting -> Done clears active pointer; replay returns changed=false.
	done := proto.CloneOf(compacting)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	doneChanged, err := m.TrySaveShardSplitTask(ctx, compacting, done)
	require.NoError(t, err)
	require.True(t, doneChanged)
	doneReplay, err := m.TrySaveShardSplitTask(ctx, compacting, done)
	require.NoError(t, err)
	require.False(t, doneReplay)
	require.NoError(t, m.RecoverShardSplits(ctx))
	active, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// New Preparing task can be created and dropped via TryDropUnbroadcastShardSplit.
	prep2 := proto.CloneOf(task)
	prep2.TaskId = 91
	created, err := m.TrySaveShardSplitTask(ctx, nil, prep2)
	require.NoError(t, err)
	require.True(t, created)
	dropped, err := m.TryDropUnbroadcastShardSplit(ctx, prep2)
	require.NoError(t, err)
	require.True(t, dropped)
	active, err = m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// RecoverShardSplits detects active-pointer mismatch.
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, prep2))
	cat := m.Catalog.(*catalogkv.Catalog)
	require.NoError(t, cat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/19", "999"))
	require.Error(t, m.RecoverShardSplits(ctx))

	// Non-ShardSplitCatalog Meta fails closed on write ops and returns empty on reads.
	unimplMeta := &Meta{}
	require.NoError(t, unimplMeta.RecoverShardSplits(ctx))
	gotNil, err := unimplMeta.GetShardSplitTask(ctx, 19, 90)
	require.NoError(t, err)
	require.Nil(t, gotNil)
	listNil, err := unimplMeta.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Nil(t, listNil)
	droppedID, err := unimplMeta.CompleteDroppedShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Zero(t, droppedID)
	_, err = unimplMeta.TrySaveShardSplitTask(ctx, nil, task)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	_, err = unimplMeta.TryDropUnbroadcastShardSplit(ctx, task)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

func TestShardSplitIncomingTargetAndAdmission(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)
	listed := m.ActiveShardSplits()
	require.Len(t, listed, 1)
	listed[0].TargetVchannels[0] = "different"
	got, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	require.NoError(t, err)
	require.Equal(t, "a", got)
	for _, op := range []string{"CreatePartition", "CreateIndex", "DropIndex", "AlterIndex", "Import"} {
		require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, op), op)
	}
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropPartition"), merr.ErrServiceNotReady)
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "AlterCollection"), merr.ErrServiceNotReady)

	for _, step := range []struct {
		state                   datapb.ShardSplitTaskState
		allowIndex, allowImport bool
		segmentErr              error
	}{
		{datapb.ShardSplitTaskState_ShardSplitSwitching, false, false, nil},
		{datapb.ShardSplitTaskState_ShardSplitDraining, true, true, nil},
		{datapb.ShardSplitTaskState_ShardSplitRetiringSource, true, true, merr.ErrDataIntegrity},
	} {
		next := proto.CloneOf(task)
		next.State = step.state
		require.NoError(t, m.SaveShardSplitTask(ctx, task, next))
		task = next
		for op, allowed := range map[string]bool{"CreateIndex": step.allowIndex, "Import": step.allowImport} {
			err := m.CheckShardSplitOperation(ctx, task.CollectionId, op)
			if allowed {
				require.NoError(t, err, "%v in %s", op, step.state)
			} else {
				require.ErrorIs(t, err, merr.ErrServiceNotReady, "%v in %s", op, step.state)
			}
		}
		_, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "b")
		require.ErrorIs(t, err, step.segmentErr)
	}
	require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropCollection"))
	require.NoError(t, m.BeginDroppedShardSplit(ctx, task.CollectionId))
	require.NoError(t, m.BeginDroppedShardSplit(ctx, task.CollectionId))
	_, err = m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "CreateIndex"), merr.ErrServiceNotReady)
}

func TestShardSplitIncomingTargetAfterDropAndStateFallback(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)
	droppedID, err := m.CompleteDroppedShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, task.TaskId, droppedID)
	require.Empty(t, m.ActiveShardSplits())
	require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropPartition"))

	_, err = m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	for _, tc := range []struct {
		state   etcdpb.ShardState
		target  string
		wantErr error
	}{
		{etcdpb.ShardState_ShardNormal, "a", nil},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "a", merr.ErrServiceNotReady},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "old-target", nil},
		{etcdpb.ShardState_ShardFenced, "a", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardRetired, "a", merr.ErrDataIntegrity},
	} {
		m.MetaStore.PutCollection(&CollectionInfo{ID: task.CollectionId, VChannelNames: []string{"s", "a"}, ShardInfos: []*etcdpb.CollectionShardInfo{{State: tc.state}, {}}})
		target, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", tc.target)
		require.ErrorIs(t, err, tc.wantErr, tc.state)
		require.Empty(t, target)
	}
}

type ambiguousSplitCatalog struct {
	*catalogkv.Catalog
	failSaveOnce   bool
	failActiveOnce bool
	failDropOnce   bool
}

func (c *ambiguousSplitCatalog) SaveShardSplitTask(ctx context.Context, prev, next *datapb.ShardSplitTaskInfo) error {
	err := c.Catalog.SaveShardSplitTask(ctx, prev, next)
	if err == nil && c.failSaveOnce {
		c.failSaveOnce = false
		return context.DeadlineExceeded
	}
	return err
}

func (c *ambiguousSplitCatalog) ActiveShardSplit(ctx context.Context, coll int64) (*datapb.ShardSplitTaskInfo, error) {
	if c.failActiveOnce {
		c.failActiveOnce = false
		return nil, context.DeadlineExceeded
	}
	return c.Catalog.ActiveShardSplit(ctx, coll)
}

func (c *ambiguousSplitCatalog) DropShardSplitTask(ctx context.Context, task *datapb.ShardSplitTaskInfo) error {
	if c.failDropOnce {
		c.failDropOnce = false
		return context.DeadlineExceeded
	}
	return c.Catalog.DropShardSplitTask(ctx, task)
}

func TestAmbiguousSplitSaveQuarantineAndReconcile(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)
	rawCat := m.Catalog.(*catalogkv.Catalog)
	wrapped := &ambiguousSplitCatalog{Catalog: rawCat}
	m.Catalog = wrapped

	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting

	// Ambiguous SaveShardSplitTask (committed in etcd, RPC + reconcile read both failed) quarantines collection.
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, task, compacting), context.DeadlineExceeded)
	require.True(t, m.HasActiveOrHistoricalShardSplit(task.CollectionId))

	// Next ActiveShardSplit reconciles from catalog and clears quarantine.
	reconciled, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, reconciled.GetState())

	// Ambiguous SaveShardSplitTask where follow-up ActiveShardSplit succeeds converges immediately.
	done := proto.CloneOf(compacting)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	wrapped.failSaveOnce = true
	changed, err := m.TrySaveShardSplitTask(ctx, compacting, done)
	require.NoError(t, err)
	require.True(t, changed)
	active, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// GetShardSplitTask point-loads terminal task; CompleteDroppedShardSplit sweeps collection prefix.
	terminal, err := m.GetShardSplitTask(ctx, task.CollectionId, task.GetTaskId())
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDone, terminal.GetState())
	droppedID, err := m.CompleteDroppedShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Zero(t, droppedID)
	swept, err := m.GetShardSplitTask(ctx, task.CollectionId, task.GetTaskId())
	require.NoError(t, err)
	require.Nil(t, swept)

	// Drop failure triggers reconcile without deleting active state.
	prep := proto.CloneOf(task)
	prep.TaskId = 95
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, prep))
	wrapped.failDropOnce = true
	_, err = m.TryDropUnbroadcastShardSplit(ctx, prep)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	stillActive, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.EqualValues(t, 95, stillActive.GetTaskId())
}

func TestHasActiveOrHistoricalShardSplitAndSegmentGrouping(t *testing.T) {
	ctx := t.Context()
	m := NewEmptyTestMeta()
	m.Ctx = ctx
	require.False(t, m.HasActiveOrHistoricalShardSplit(10))

	m.activeShardSplits.Store(int64(10), &datapb.ShardSplitTaskInfo{CollectionId: 10, TaskId: 1})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	m.activeShardSplits.Delete(int64(10))

	m.quarantinedShardSplits.Store(int64(10), struct{}{})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	m.quarantinedShardSplits.Delete(int64(10))

	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, ShardModulus: 2})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))

	// GetSegmentsChanPart keeps untagged and per-target segments in separate groups.
	m.Segments.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{ID: 1, CollectionID: 10, PartitionID: 2, InsertChannel: "s", State: commonpb.SegmentState_Flushed}))
	m.Segments.SetSegment(2, NewSegmentInfo(&datapb.SegmentInfo{ID: 2, CollectionID: 10, PartitionID: 2, InsertChannel: "s", SplitTargetVchannel: "a", State: commonpb.SegmentState_Flushed}))
	m.Segments.SetSegment(3, NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 10, PartitionID: 2, InsertChannel: "s", SplitTargetVchannel: "b", State: commonpb.SegmentState_Flushed}))
	m.Segments.SetSegment(4, NewSegmentInfo(&datapb.SegmentInfo{ID: 4, CollectionID: 10, PartitionID: 2, InsertChannel: "s", SplitTargetVchannel: "a", State: commonpb.SegmentState_Flushed}))
	groups := GetSegmentsChanPart(m, 10)
	require.Len(t, groups, 3)

	// CreateL0Operator records SplitTargetVchannel on the new L0 segment.
	pack := &UpdateSegmentPack{Meta: m, Segments: make(map[int64]*SegmentInfo)}
	require.True(t, CreateL0Operator(10, 2, 100, "s", "a")(pack))
	require.Equal(t, "a", pack.Segments[100].GetSplitTargetVchannel())
	require.Equal(t, datapb.SegmentLevel_L0, pack.Segments[100].GetLevel())

	// CompleteCompactionMutation rejects mixed SplitTargetVchannel inputs.
	_, err := m.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		CollectionID:  10,
		Channel:       "s",
		Type:          datapb.CompactionType_MixCompaction,
		InputSegments: []int64{1, 2},
		Schema:        &schemapb.CollectionSchema{Name: "c"},
	}, &datapb.CompactionPlanResult{})
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
}
