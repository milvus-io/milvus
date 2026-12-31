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
	"github.com/milvus-io/milvus/internal/metastore"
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
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
		PrepareTimeTick: 123,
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

func TestShardSplitMetaLifecycleMultiSourceRecoveryAndErrors(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)
	require.True(t, m.HasKnownShardSplitRecords(task.CollectionId))
	require.False(t, m.HasKnownShardSplitRecords(9999))

	// Invalid tasks and CAS identity mismatches are rejected cleanly.
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, nil, nil), merr.ErrParameterInvalid)
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, nil, &datapb.ShardSplitTaskInfo{TaskId: 1}), merr.ErrParameterInvalid)
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, &datapb.ShardSplitTaskInfo{CollectionId: 99, TaskId: 90, SourceVchannel: "s"}, task), merr.ErrParameterInvalid)

	// Idempotent duplicate create on same source succeeds; conflicting task on same source rejects.
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, task))
	sameSrcConflict := proto.CloneOf(task)
	sameSrcConflict.TaskId = 91
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, nil, sameSrcConflict), merr.ErrServiceNotReady)

	// Multi-source active entries on the same collection persist and recover cleanly without ErrDataIntegrity.
	task2 := &datapb.ShardSplitTaskInfo{
		CollectionId:    task.CollectionId,
		TaskId:          92,
		SourceVchannel:  "s2",
		TargetVchannels: []string{"c", "d"},
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
		PrepareTimeTick: 200,
	}
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, task2))
	require.Len(t, m.ActiveShardSplitsOfCollection(task.CollectionId), 2)
	require.True(t, proto.Equal(task, m.ActiveShardSplitBySource(task.CollectionId, "s")))
	require.True(t, proto.Equal(task2, m.ActiveShardSplitBySource(task.CollectionId, "s2")))

	// RecoverShardSplits restores both active tasks on the same collection.
	m.splitMu.Lock()
	m.activeShardSplits = nil
	m.knownSplitCollections = nil
	m.splitMu.Unlock()
	require.NoError(t, m.RecoverShardSplits(ctx, nil))
	require.Len(t, m.ActiveShardSplitsOfCollection(task.CollectionId), 2)
	earliest, err := m.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.EqualValues(t, 90, earliest.GetTaskId())

	// Transitioning task2 -> Done clears only s2's active pointer while keeping s active.
	done2 := proto.CloneOf(task2)
	done2.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, m.SaveShardSplitTask(ctx, task2, done2))
	require.NoError(t, m.SaveShardSplitTask(ctx, task2, done2)) // idempotent replay
	require.Nil(t, m.ActiveShardSplitBySource(task.CollectionId, "s2"))
	require.NotNil(t, m.ActiveShardSplitBySource(task.CollectionId, "s"))

	// Transitioning task -> Prewarming -> Done clears remaining active state; historical records stay tracked.
	prewarming := proto.CloneOf(task)
	prewarming.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, m.SaveShardSplitTask(ctx, task, prewarming))
	require.NoError(t, m.SaveShardSplitTask(ctx, task, prewarming)) // idempotent replay of task -> prewarming
	// Stale old expectation (trying task -> switching when persisted is prewarming) fails CAS.
	switching := proto.CloneOf(prewarming)
	switching.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, task, switching), merr.ErrServiceNotReady)

	done1 := proto.CloneOf(prewarming)
	done1.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, m.SaveShardSplitTask(ctx, prewarming, done1))
	require.NoError(t, m.RecoverShardSplits(ctx, nil))
	require.False(t, m.HasActiveShardSplit(task.CollectionId))
	require.True(t, m.HasKnownShardSplitRecords(task.CollectionId))

	// RecoverShardSplits sweeps tasks for dropped collections and surfaces isDropped errors.
	task3 := proto.CloneOf(task)
	task3.TaskId = 93
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, task3))
	require.ErrorIs(t, m.RecoverShardSplits(ctx, func(context.Context, int64) (bool, error) {
		return false, context.DeadlineExceeded
	}), context.DeadlineExceeded)
	require.NoError(t, m.RecoverShardSplits(ctx, func(_ context.Context, cid int64) (bool, error) {
		return cid == task.CollectionId, nil
	}))
	require.False(t, m.HasActiveShardSplit(task.CollectionId))
	require.False(t, m.HasKnownShardSplitRecords(task.CollectionId))
	oldDone, err := m.GetShardSplitTask(ctx, task.CollectionId, task.TaskId)
	require.NoError(t, err)
	require.Nil(t, oldDone)

	// RecoverShardSplits detects mismatched and dangling active pointers.
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, task3))
	cat := m.Catalog.(*catalogkv.Catalog)
	require.NoError(t, cat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/19/s", "999"))
	require.ErrorIs(t, m.RecoverShardSplits(ctx, nil), merr.ErrDataIntegrity)
	require.NoError(t, cat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/19/s", "93"))
	require.NoError(t, cat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/19/orphan", "777"))
	require.ErrorIs(t, m.RecoverShardSplits(ctx, nil), merr.ErrDataIntegrity)
	require.NoError(t, cat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/19/orphan", "not-an-int"))
	require.ErrorIs(t, m.RecoverShardSplits(ctx, nil), merr.ErrDataIntegrity)

	// Nil Catalog Meta fails closed on write ops and returns empty on reads.
	unimplMeta := &Meta{}
	require.NoError(t, unimplMeta.RecoverShardSplits(ctx, nil))
	gotNil, err := unimplMeta.GetShardSplitTask(ctx, 19, 90)
	require.NoError(t, err)
	require.Nil(t, gotNil)
	require.NoError(t, unimplMeta.CleanupDroppedShardSplit(ctx, 19))
	require.ErrorIs(t, unimplMeta.SaveShardSplitTask(ctx, nil, task), merr.ErrServiceUnimplemented)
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
	// When task != nil, any target outside task.TargetVchannels (even if present in VChannelNames)
	// must fail closed with ErrDataIntegrity rather than spinning on ErrServiceNotReady.
	m.MetaStore.PutCollection(&CollectionInfo{
		ID:            task.CollectionId,
		State:         etcdpb.CollectionState_CollectionCreated,
		VChannelNames: []string{"s", "s2", "a", "b"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, SplitSourceVchannel: "s"},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, SplitSourceVchannel: "s"},
		},
	})
	_, err = m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "s")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "s2")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	for _, op := range []string{"CreatePartition", "CreateIndex", "DropIndex", "AlterIndex"} {
		require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, op), op)
	}
	require.ErrorIs(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "CreateSnapshot"), merr.ErrServiceNotReady)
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
	require.False(t, m.HasKnownShardSplitRecords(task.CollectionId))
	// Second CleanupDroppedShardSplit on unknown collection is a zero-I/O no-op.
	require.NoError(t, m.CleanupDroppedShardSplit(ctx, task.CollectionId))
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
		{etcdpb.ShardState_ShardSplitSourcePreparing, "s", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "s2", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "other-target", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardSplitSourcePreparing, "old-target", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardFenced, "a", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardRetired, "a", merr.ErrDataIntegrity},
	} {
		m.MetaStore.PutCollection(&CollectionInfo{
			ID:            task.CollectionId,
			State:         etcdpb.CollectionState_CollectionCreated,
			VChannelNames: []string{"s", "s2", "a", "other-target"},
			ShardInfos: []*etcdpb.CollectionShardInfo{
				{State: tc.state},
				{State: etcdpb.ShardState_ShardNormal},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, SplitSourceVchannel: "s"},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, SplitSourceVchannel: "s2"},
			},
		})
		target, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", tc.target)
		require.ErrorIs(t, err, tc.wantErr, "%s target=%q", tc.state, tc.target)
		require.Empty(t, target)
	}
}

type ambiguousGenericCatalog struct {
	metastore.GenericCatalog
	mu               sync.Mutex
	failUpdateOnce   bool
	failReadbackOnce bool
	updateCalls      int
}

func (c *ambiguousGenericCatalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	c.mu.Lock()
	c.updateCalls++
	c.mu.Unlock()
	err := c.GenericCatalog.UpdateAtomic(ctx, actions...)
	c.mu.Lock()
	fail := err == nil && c.failUpdateOnce
	if fail {
		c.failUpdateOnce = false
	}
	c.mu.Unlock()
	if fail {
		return context.DeadlineExceeded
	}
	return err
}

func (c *ambiguousGenericCatalog) Get(ctx context.Context, t *metastore.ModelType, coordinate []string) (any, metastore.Revision, error) {
	c.mu.Lock()
	fail := c.failReadbackOnce
	if fail {
		c.failReadbackOnce = false
	}
	c.mu.Unlock()
	if fail {
		return nil, 0, context.DeadlineExceeded
	}
	return c.GenericCatalog.Get(ctx, t, coordinate)
}

func TestAmbiguousSplitSaveReadbackAndZeroIOCleanup(t *testing.T) {
	ctx := t.Context()
	m, task := splitMetaFixture(t)
	wrapped := &ambiguousGenericCatalog{GenericCatalog: m.Catalog}
	m.Catalog = wrapped

	prewarm := proto.CloneOf(task)
	prewarm.State = datapb.ShardSplitTaskState_ShardSplitPrewarming

	// 1. UpdateAtomic commits in etcd, loses RPC response, and immediate Get readback reconciles to success!
	wrapped.failUpdateOnce = true
	require.NoError(t, m.SaveShardSplitTask(ctx, task, prewarm))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, m.ActiveShardSplitBySource(task.CollectionId, "s").GetState())

	// 2. UpdateAtomic commits in etcd, loses RPC response, AND immediate Get readback fails -> surfaces error,
	// and subsequent retry converges idempotently via pre-write Get check.
	done := proto.CloneOf(prewarm)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	wrapped.failUpdateOnce = true
	wrapped.failReadbackOnce = true
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, prewarm, done), context.DeadlineExceeded)
	require.NoError(t, m.SaveShardSplitTask(ctx, prewarm, done))
	require.False(t, m.HasActiveShardSplit(task.CollectionId))

	// 3. CleanupDroppedShardSplit on a collection that NEVER split performs zero UpdateAtomic calls.
	beforeCalls := wrapped.updateCalls
	require.NoError(t, m.CleanupDroppedShardSplit(ctx, 888888))
	require.Equal(t, beforeCalls, wrapped.updateCalls)

	// CleanupDroppedShardSplit on known split collection issues exactly 1 UpdateAtomic subtree cleanup.
	require.NoError(t, m.CleanupDroppedShardSplit(ctx, task.CollectionId))
	require.Equal(t, beforeCalls+1, wrapped.updateCalls)
	swept, err := m.GetShardSplitTask(ctx, task.CollectionId, task.TaskId)
	require.NoError(t, err)
	require.Nil(t, swept)

	// 4. HydrateShardSplitTask reconciles in-memory state when initial creation committed
	// in etcd under ambiguous timeout + failed readback, and rejects pointer mismatches.
	freshTask := &datapb.ShardSplitTaskInfo{
		CollectionId:    77,
		TaskId:          7701,
		SourceVchannel:  "s77",
		TargetVchannels: []string{"t77a", "t77b"},
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
		PrepareTimeTick: 420,
	}
	wrapped.failUpdateOnce = true
	wrapped.failReadbackOnce = true
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, nil, freshTask), context.DeadlineExceeded)
	require.Nil(t, m.ActiveShardSplitBySource(77, "s77"))
	require.False(t, m.HasKnownShardSplitRecords(77))

	require.NoError(t, m.HydrateShardSplitTask(ctx, 77, 7701))
	require.EqualValues(t, 420, m.ActiveShardSplitBySource(77, "s77").GetPrepareTimeTick())
	require.True(t, m.HasKnownShardSplitRecords(77))

	// Conflicting in-memory active task for the same source fails closed.
	m.splitMu.Lock()
	m.activeShardSplits[77]["s77"] = &datapb.ShardSplitTaskInfo{CollectionId: 77, TaskId: 9999, SourceVchannel: "s77"}
	m.splitMu.Unlock()
	require.ErrorIs(t, m.HydrateShardSplitTask(ctx, 77, 7701), merr.ErrDataIntegrity)

	// Missing or mismatched active pointer fails closed with ErrDataIntegrity.
	m.splitMu.Lock()
	delete(m.activeShardSplits, 77)
	m.splitMu.Unlock()
	rawCat := wrapped.GenericCatalog.(*catalogkv.Catalog)
	require.NoError(t, rawCat.MetaKv.Save(ctx, "datacoord-meta/shard-split-active/77/s77", "8888"))
	require.ErrorIs(t, m.HydrateShardSplitTask(ctx, 77, 7701), merr.ErrDataIntegrity)
	require.NoError(t, rawCat.MetaKv.Remove(ctx, "datacoord-meta/shard-split-active/77/s77"))
	require.ErrorIs(t, m.HydrateShardSplitTask(ctx, 77, 7701), merr.ErrDataIntegrity)

	// Hydrating a completed (Done) historical task marks knownSplitCollections without reactivating it.
	doneTask := proto.CloneOf(freshTask)
	doneTask.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, wrapped.GenericCatalog.UpdateAtomic(ctx, metastore.SaveShardSplitTask(doneTask)))
	m.splitMu.Lock()
	delete(m.knownSplitCollections, 77)
	m.splitMu.Unlock()
	require.NoError(t, m.HydrateShardSplitTask(ctx, 77, 7701))
	require.False(t, m.HasActiveShardSplit(77))
	require.True(t, m.HasKnownShardSplitRecords(77))
	require.ErrorIs(t, (&Meta{}).HydrateShardSplitTask(ctx, 77, 7701), merr.ErrServiceUnimplemented)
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
	require.False(t, m.IsShardSplitSource(10, "s0"))

	// Published ShardSplitSourcePreparing / ShardFenced in MetaStore marks IsShardSplitSource even before task save.
	m.MetaStore.PutCollection(&CollectionInfo{
		ID:            10,
		VChannelNames: []string{"s0", "s1"},
		ShardModulus:  2,
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal},
		},
	})
	require.True(t, m.IsShardSplitSource(10, "s0"))
	require.False(t, m.IsShardSplitSource(10, "s1"))
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))

	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, VChannelNames: []string{"s0", "s1"}})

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
	m.activeShardSplits = map[int64]map[string]*datapb.ShardSplitTaskInfo{
		10: {"s0": {CollectionId: 10, TaskId: 1, SourceVchannel: "s0", State: datapb.ShardSplitTaskState_ShardSplitCompacting}},
	}
	m.splitMu.Unlock()
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	require.True(t, m.IsShardSplitSource(10, "s0"))
	require.False(t, m.IsShardSplitSource(10, "s1"))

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
