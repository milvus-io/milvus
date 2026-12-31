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
	"sync"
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
	m.MetaStore.PutCollection(&CollectionInfo{
		ID:            19,
		State:         etcdpb.CollectionState_CollectionCreated,
		VChannelNames: []string{"s", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}, SplitSourceVchannel: "s"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}, SplitSourceVchannel: "s"},
		},
	})
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, tsk))
	return m, tsk
}

func TestShardSplitMetaLifecycleRecoveryAndErrors(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)

	// RecoverShardSplits restores active tasks and skips Done tasks.
	m.splitMu.Lock()
	delete(m.activeShardSplits, task.CollectionId)
	m.splitMu.Unlock()
	require.NoError(t, m.RecoverShardSplits(ctx, nil))
	recovered, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.True(t, proto.Equal(task, recovered))

	// Preparing -> Compacting transition via SaveShardSplitTask (fresh + idempotent replay).
	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	require.NoError(t, m.SaveShardSplitTask(ctx, task, compacting))
	require.NoError(t, m.SaveShardSplitTask(ctx, task, compacting))

	// DropUnbroadcastShardSplit ignores nil and non-Preparing states.
	require.NoError(t, m.DropUnbroadcastShardSplit(ctx, nil))
	require.NoError(t, m.DropUnbroadcastShardSplit(ctx, compacting))

	// Compacting -> Done clears active pointer; replay converges idempotently.
	done := proto.CloneOf(compacting)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, m.SaveShardSplitTask(ctx, compacting, done))
	require.NoError(t, m.SaveShardSplitTask(ctx, compacting, done))
	require.NoError(t, m.RecoverShardSplits(ctx, nil))
	active, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// New Preparing task can be created and dropped via DropUnbroadcastShardSplit.
	prep2 := proto.CloneOf(task)
	prep2.TaskId = 91
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, prep2))
	require.NoError(t, m.DropUnbroadcastShardSplit(ctx, prep2))
	active, err = m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// RecoverShardSplits sweeps tasks for dropped collections and surfaces isDropped errors.
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, prep2))
	require.ErrorIs(t, m.RecoverShardSplits(ctx, func(context.Context, int64) (bool, error) {
		return false, context.DeadlineExceeded
	}), context.DeadlineExceeded)
	require.NoError(t, m.RecoverShardSplits(ctx, func(_ context.Context, cid int64) (bool, error) {
		return cid == task.CollectionId, nil
	}))
	active, err = m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)
	oldDone, err := m.GetShardSplitTask(ctx, task.CollectionId, task.TaskId)
	require.NoError(t, err)
	require.Nil(t, oldDone)

	// RecoverShardSplits detects active-pointer mismatch.
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, prep2))
	// Saving a concurrent task for a different source on the same collection is rejected.
	otherSrc := proto.CloneOf(prep2)
	otherSrc.TaskId = 92
	otherSrc.SourceVchannel = "s2"
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, nil, otherSrc), merr.ErrServiceNotReady)
	cat := m.Catalog.(*catalogkv.Catalog)
	require.NoError(t, cat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/19/s", "999"))
	require.Error(t, m.RecoverShardSplits(ctx, nil))

	// Non-ShardSplitCatalog Meta fails closed on write ops and returns empty on reads.
	unimplMeta := &Meta{}
	require.NoError(t, unimplMeta.RecoverShardSplits(ctx, nil))
	gotNil, err := unimplMeta.GetShardSplitTask(ctx, 19, 90)
	require.NoError(t, err)
	require.Nil(t, gotNil)
	require.NoError(t, unimplMeta.CleanupDroppedShardSplit(ctx, 19))
	require.ErrorIs(t, unimplMeta.SaveShardSplitTask(ctx, nil, task), merr.ErrServiceUnimplemented)
	require.ErrorIs(t, unimplMeta.DropUnbroadcastShardSplit(ctx, task), merr.ErrServiceUnimplemented)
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
	for _, op := range []string{"CreatePartition", "CreateIndex", "DropIndex", "AlterIndex"} {
		require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, op), op)
	}
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "Import"), merr.ErrServiceNotReady)
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropPartition"), merr.ErrServiceNotReady)
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "AlterCollection"), merr.ErrServiceNotReady)

	for _, step := range []struct {
		state      datapb.ShardSplitTaskState
		allowIndex bool
		segmentErr error
	}{
		{datapb.ShardSplitTaskState_ShardSplitSwitching, false, nil},
		{datapb.ShardSplitTaskState_ShardSplitDraining, true, nil},
		{datapb.ShardSplitTaskState_ShardSplitRetiringSource, true, merr.ErrDataIntegrity},
	} {
		next := proto.CloneOf(task)
		next.State = step.state
		require.NoError(t, m.SaveShardSplitTask(ctx, task, next))
		task = next
		err := m.CheckShardSplitOperation(ctx, task.CollectionId, "CreateIndex")
		if step.allowIndex {
			require.NoError(t, err, "CreateIndex in %s", step.state)
		} else {
			require.ErrorIs(t, err, merr.ErrServiceNotReady, "CreateIndex in %s", step.state)
		}
		require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "Import"), merr.ErrServiceNotReady, "Import in %s", step.state)
		_, err = m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "b")
		require.ErrorIs(t, err, step.segmentErr)
	}
	require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropCollection"))
	// Dropping collection state in MetaStore immediately rejects incoming split segments and non-Drop DDLs.
	m.MetaStore.PutCollection(&CollectionInfo{ID: task.CollectionId, State: etcdpb.CollectionState_CollectionDropping})
	_, err = m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "CreateIndex"), merr.ErrServiceNotReady)
}

func TestShardSplitIncomingTargetAfterDropAndStateFallback(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)
	require.NoError(t, m.CleanupDroppedShardSplit(ctx, task.CollectionId))
	require.Empty(t, m.ActiveShardSplits())
	require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropPartition"))

	m.MetaStore.RemoveCollection(task.CollectionId)
	_, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	for _, tc := range []struct {
		state   etcdpb.ShardState
		target  string
		wantErr error
	}{
		{etcdpb.ShardState_ShardNormal, "", nil},
		{etcdpb.ShardState_ShardNormal, "a", merr.ErrServiceNotReady},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "", nil},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "a", merr.ErrServiceNotReady},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "old-target", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardFenced, "a", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardRetired, "a", merr.ErrDataIntegrity},
	} {
		m.MetaStore.PutCollection(&CollectionInfo{
			ID:            task.CollectionId,
			State:         etcdpb.CollectionState_CollectionCreated,
			VChannelNames: []string{"s", "a"},
			ShardInfos:    []*etcdpb.CollectionShardInfo{{State: tc.state}, {}},
		})
		target, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", tc.target)
		require.ErrorIs(t, err, tc.wantErr, "%s target=%q", tc.state, tc.target)
		require.Empty(t, target)
	}
}

type ambiguousSplitCatalog struct {
	*catalogkv.Catalog
	mu             sync.Mutex
	failSaveOnce   bool
	failActiveOnce bool
	failDropOnce   bool
}

func (c *ambiguousSplitCatalog) SaveShardSplitTask(ctx context.Context, prev, next *datapb.ShardSplitTaskInfo) error {
	err := c.Catalog.SaveShardSplitTask(ctx, prev, next)
	c.mu.Lock()
	fail := err == nil && c.failSaveOnce
	if fail {
		c.failSaveOnce = false
	}
	c.mu.Unlock()
	if fail {
		return context.DeadlineExceeded
	}
	return err
}

func (c *ambiguousSplitCatalog) ActiveShardSplit(ctx context.Context, coll int64) (*datapb.ShardSplitTaskInfo, error) {
	c.mu.Lock()
	fail := c.failActiveOnce
	if fail {
		c.failActiveOnce = false
	}
	c.mu.Unlock()
	if fail {
		return nil, context.DeadlineExceeded
	}
	return c.Catalog.ActiveShardSplit(ctx, coll)
}

func (c *ambiguousSplitCatalog) DropShardSplitTask(ctx context.Context, task *datapb.ShardSplitTaskInfo) error {
	c.mu.Lock()
	fail := c.failDropOnce
	if fail {
		c.failDropOnce = false
	}
	c.mu.Unlock()
	if fail {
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
	require.Equal(t, []int64{task.CollectionId}, m.QuarantinedShardSplits())

	// Concurrent reader reconciling quarantine and writer saving next state serialize cleanly under LockShardSplit.
	done := proto.CloneOf(compacting)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	var wg sync.WaitGroup
	wg.Add(2)
	var readErr, writeErr error
	go func() {
		defer wg.Done()
		_, readErr = m.ActiveShardSplit(ctx, task.CollectionId)
	}()
	go func() {
		defer wg.Done()
		writeErr = m.SaveShardSplitTask(ctx, compacting, done)
	}()
	wg.Wait()
	require.NoError(t, readErr)
	require.NoError(t, writeErr)
	require.Empty(t, m.QuarantinedShardSplits())
	active, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// GetShardSplitTask point-loads terminal task; CleanupDroppedShardSplit sweeps collection prefix.
	terminal, err := m.GetShardSplitTask(ctx, task.CollectionId, task.GetTaskId())
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDone, terminal.GetState())
	require.NoError(t, m.CleanupDroppedShardSplit(ctx, task.CollectionId))
	swept, err := m.GetShardSplitTask(ctx, task.CollectionId, task.GetTaskId())
	require.NoError(t, err)
	require.Nil(t, swept)

	// Initial ambiguous SaveShardSplitTask(ctx, nil, prep) quarantines without an activeShardSplits entry,
	// stays visible via QuarantinedShardSplits, and reconciles cleanly under LockShardSplit (no self-deadlock
	// via IncomingShardSplitTarget).
	prep := proto.CloneOf(task)
	prep.TaskId = 95
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, nil, prep), context.DeadlineExceeded)
	require.Empty(t, m.ActiveShardSplits())
	require.Equal(t, []int64{task.CollectionId}, m.QuarantinedShardSplits())

	unlock := m.LockShardSplit(task.CollectionId)
	gotTarget, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	unlock()
	require.NoError(t, err)
	require.Equal(t, "a", gotTarget)
	require.Empty(t, m.QuarantinedShardSplits())
	require.Len(t, m.ActiveShardSplits(), 1)

	// Drop failure triggers reconcile without deleting active state.
	wrapped.failDropOnce = true
	require.ErrorIs(t, m.DropUnbroadcastShardSplit(ctx, prep), context.DeadlineExceeded)
	stillActive, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.EqualValues(t, 95, stillActive.GetTaskId())
}

func TestHasActiveOrHistoricalShardSplitAndSegmentGrouping(t *testing.T) {
	ctx := t.Context()
	m := NewEmptyTestMeta()
	m.Ctx = ctx
	require.False(t, m.HasActiveOrHistoricalShardSplit(10))

	// Normal unsplit collection with populated ShardInfos (ShardModulus == 0) must return false
	// so segment allocations, L0 flushes, and compactions stay unlocked/concurrent.
	m.MetaStore.PutCollection(&CollectionInfo{
		ID:            10,
		VChannelNames: []string{"s0", "s1"},
		ShardModulus:  0,
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardNormal},
			{State: etcdpb.ShardState_ShardNormal},
		},
	})
	require.False(t, m.HasActiveOrHistoricalShardSplit(10))

	// CompleteCompactionMutation skips LockShardSplit for unsplit collections: calling it while
	// holding LockShardSplit(10) must not deadlock.
	m.Segments.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{ID: 1, CollectionID: 10, PartitionID: 2, InsertChannel: "s", State: commonpb.SegmentState_Flushed}))
	m.Segments.SetSegment(2, NewSegmentInfo(&datapb.SegmentInfo{ID: 2, CollectionID: 10, PartitionID: 2, InsertChannel: "s", SplitTargetVchannel: "a", State: commonpb.SegmentState_Flushed}))
	unlock := m.LockShardSplit(10)
	_, err := m.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		CollectionID:  10,
		Channel:       "s",
		Type:          datapb.CompactionType_MixCompaction,
		InputSegments: []int64{1, 2},
		Schema:        &schemapb.CollectionSchema{Name: "c"},
	}, &datapb.CompactionPlanResult{})
	unlock()
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)

	m.splitMu.Lock()
	m.activeShardSplits = map[int64]*datapb.ShardSplitTaskInfo{
		10: {CollectionId: 10, TaskId: 1, SourceVchannel: "s0", State: datapb.ShardSplitTaskState_ShardSplitPreparing},
		11: {CollectionId: 11, TaskId: 2, SourceVchannel: "s1", State: datapb.ShardSplitTaskState_ShardSplitCompacting},
	}
	m.splitMu.Unlock()
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	require.True(t, m.IsShardSplitSource(10, "s0"))
	require.False(t, m.IsShardSplitSource(10, "s1"))
	actionable := m.ActionableShardSplits(func(t *datapb.ShardSplitTaskInfo) bool {
		return t.GetState() == datapb.ShardSplitTaskState_ShardSplitPreparing
	})
	require.Len(t, actionable, 1)
	require.EqualValues(t, 10, actionable[0].GetCollectionId())
	m.splitMu.Lock()
	delete(m.activeShardSplits, 10)
	delete(m.activeShardSplits, 11)
	m.splitMu.Unlock()
	require.Empty(t, m.ActionableShardSplits(func(*datapb.ShardSplitTaskInfo) bool { return true }))

	m.splitMu.Lock()
	m.quarantinedShardSplits = map[int64]struct{}{10: {}}
	m.splitMu.Unlock()
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	require.True(t, m.IsShardSplitSource(10, "any"))
	m.splitMu.Lock()
	delete(m.quarantinedShardSplits, 10)
	m.splitMu.Unlock()

	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, ShardModulus: 2})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))

	// GetSegmentsChanPart keeps untagged and per-target segments in separate groups.
	m.Segments.SetSegment(3, NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 10, PartitionID: 2, InsertChannel: "s", SplitTargetVchannel: "b", State: commonpb.SegmentState_Flushed}))
	m.Segments.SetSegment(4, NewSegmentInfo(&datapb.SegmentInfo{ID: 4, CollectionID: 10, PartitionID: 2, InsertChannel: "s", SplitTargetVchannel: "a", State: commonpb.SegmentState_Flushed}))
	groups := GetSegmentsChanPart(m, 10)
	require.Len(t, groups, 3)

	// CreateL0Operator records SplitTargetVchannel on the new L0 segment.
	pack := &UpdateSegmentPack{Meta: m, Segments: make(map[int64]*SegmentInfo)}
	require.True(t, CreateL0Operator(10, 2, 100, "s", "a")(pack))
	require.Equal(t, "a", pack.Segments[100].GetSplitTargetVchannel())
	require.Equal(t, datapb.SegmentLevel_L0, pack.Segments[100].GetLevel())
}
