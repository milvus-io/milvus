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
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func splitFixture(t *testing.T) (*Meta, *datapb.ShardSplitTaskInfo) {
	ctx := t.Context()
	m, err := newMetaWithEtcd(t, fmt.Sprintf("unittest/split-adoption/%d", time.Now().UnixNano()))
	require.NoError(t, err)
	cat := m.Catalog.(*catalogkv.Catalog)
	t.Cleanup(func() { require.NoError(t, cat.MetaKv.RemoveWithPrefix(context.Background(), "")) })
	m.DataViewManager = dataview.NewManager(cat, nil, dataview.WithRetainedSplitVersion(m.RetainedShardSplitVersion))
	_, err = m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 19, VChannels: []string{"s", "u"}, TransformStarts: map[string]uint64{"s": 20, "u": 20}})
	require.NoError(t, err)
	tsk := &datapb.ShardSplitTaskInfo{CollectionId: 19, TaskId: 90, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, State: datapb.ShardSplitTaskState_ShardSplitPrewarming}
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, tsk))
	bases := []dataview.LoadableSegment{}
	for i, target := range []string{"a", "b"} {
		id := int64(i + 31)
		seg := &datapb.SegmentInfo{ID: id, CollectionID: 19, PartitionID: 7, InsertChannel: "s", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, SplitTargetVchannel: target, DataVersion: 2, TransformStartAfterTimetick: 60}
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(seg)))
		bases = append(bases, dataview.LoadableSegment{SegmentID: id, PartitionID: 7, VChannel: "s", ManifestVersion: 2, TransformStartAfterTimetick: 60})
	}
	v, commit, abort, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 19, Segments: bases, GrowingTransformStarts: map[string]uint64{"s": 60}})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, cat.SaveDataView(ctx, v))
	commit()
	return m, tsk
}

func TestShardSplitAdoptionReloadCleanupAndGC(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	v, err := m.PublishShardSplitPrewarm(ctx, task)
	require.NoError(t, err)
	same, err := m.PublishShardSplitPrewarm(ctx, task)
	require.NoError(t, err)
	require.Equal(t, v, same)
	ref, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	var warmed []int64
	for _, s := range ref.DataView().GetShards() {
		if s.GetSplitPrewarm() {
			warmed = append(warmed, s.GetPartitions()[0].GetSegmentIds()...)
		}
	}
	ref.Deref()
	require.ElementsMatch(t, []int64{31, 32}, warmed)
	fence := proto.CloneOf(task)
	fence.State = datapb.ShardSplitTaskState_ShardSplitFencing
	fence.FenceTimeTick = 60
	require.NoError(t, m.SaveShardSplitTask(ctx, task, fence))
	require.Error(t, m.AdoptShardSplit(ctx, fence))
	require.NoError(t, m.UpdateChannelCheckpoint(ctx, "s", &msgpb.MsgPosition{ChannelName: "s", MsgID: []byte{1}, Timestamp: 60}))
	wal := mock_metastore.NewMockStreamingNodeCataLog(t)
	m.StreamingNodeCatalog = wal
	local := &streamingpb.VChannelMeta{Split: &streamingpb.VChannelSplitState{SplitTaskId: fence.TaskId, FenceTimeTick: 60}}
	wal.EXPECT().GetVChannelBase(ctx, "s", "s").Return(local, nil)
	require.Error(t, m.AdoptShardSplit(ctx, fence))
	local.TransformMaterializedTimeTick = 60
	l0 := &datapb.SegmentInfo{ID: 33, CollectionID: 19, PartitionID: 7, InsertChannel: "s", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0}
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(l0)))
	require.Error(t, m.AdoptShardSplit(ctx, fence))
	dropped := proto.CloneOf(l0)
	dropped.State = commonpb.SegmentState_Dropped
	require.NoError(t, m.Catalog.Update(ctx, metastore.UpdateSegment(dropped)))
	m.Segments.PublishSegments([]*SegmentInfo{NewSegmentInfo(dropped)})
	require.NoError(t, m.AdoptShardSplit(ctx, fence))
	active, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitActivating, active.State)
	require.Equal(t, "a", m.Segments.GetSegment(31).GetInsertChannel())
	require.Equal(t, "b", m.Segments.GetSegment(32).GetInsertChannel())
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 19, 1))
	retained, err := m.DataViewManager.Get(ctx, 19, active.SourceDataviewVersion)
	require.NoError(t, err)
	require.NotNil(t, retained)
	retained.Deref()
	records, err := m.Catalog.ListSegments(ctx, 19)
	require.NoError(t, err)
	for _, s := range records {
		if s.ID == 31 {
			require.Equal(t, "a", s.InsertChannel)
			require.Empty(t, s.SplitTargetVchannel)
		}
	}
	changed := m.Segments.GetSegment(31).Clone()
	changed.DataVersion++
	changed.TransformStartAfterTimetick = 80
	require.NoError(t, m.Catalog.Update(ctx, metastore.UpdateSegment(changed.SegmentInfo)))
	m.Segments.PublishSegments([]*SegmentInfo{changed})
	require.NoError(t, m.CleanShardSplitAdoption(ctx, active))
	require.NoError(t, m.CleanShardSplitAdoption(ctx, active))
	records, err = m.Catalog.ListSegments(ctx, 19)
	require.NoError(t, err)
	for _, s := range records {
		if s.ID == 31 {
			require.Equal(t, int32(3), s.DataVersion)
			require.Equal(t, uint64(80), s.TransformStartAfterTimetick)
		}
	}
	done := proto.CloneOf(active)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, m.SaveShardSplitTask(ctx, active, done))
	require.NoError(t, m.RecoverShardSplits(ctx))
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 19, 1))
	old, err := m.DataViewManager.Get(ctx, 19, active.SourceDataviewVersion)
	require.NoError(t, err)
	require.Nil(t, old)
}

func TestShardSplitAbortKeepsSourceAndRemovesWarmViews(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	_, err := m.PublishShardSplitPrewarm(ctx, task)
	require.NoError(t, err)
	abort := proto.CloneOf(task)
	abort.State = datapb.ShardSplitTaskState_ShardSplitAborting
	require.Error(t, m.AbortShardSplit(ctx, abort))
	require.NoError(t, m.SaveShardSplitTask(ctx, task, abort))
	require.NoError(t, m.AbortShardSplit(ctx, abort))
	require.NoError(t, m.AbortShardSplit(ctx, abort))
	ref, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	defer ref.Deref()
	require.Len(t, ref.DataView().Shards, 2)
	require.Equal(t, "s", m.Segments.GetSegment(31).GetInsertChannel())
	require.Empty(t, m.Segments.GetSegment(31).GetSplitTargetVchannel())
	require.NoError(t, m.CompleteDroppedShardSplit(ctx, abort.CollectionId, nil))
	require.NoError(t, m.CompleteDroppedShardSplit(ctx, abort.CollectionId, nil))
	active, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Nil(t, active)
}

func TestShardSplitMembershipRejectsStaleSource(t *testing.T) {
	task := &datapb.ShardSplitTaskInfo{SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, FenceTimeTick: 30}
	view := &viewpb.DataViewOfCollection{Shards: []*viewpb.DataViewOfShard{{Vchannel: "s", GrowingTransformStartAfterTimetick: 30, Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 7, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}, SegmentTransformStartAfterTimeticks: []uint64{20}}}}}}
	source := map[int64]*SegmentInfo{1: NewSegmentInfo(&datapb.SegmentInfo{ID: 1, SplitTargetVchannel: "a", TransformStartAfterTimetick: 30})}
	require.Error(t, prepareSplitMembership(view, task, source, true))
	require.Error(t, prepareSplitMembership(view, task, nil, false))
	source[1].SplitTargetVchannel = "unknown"
	require.Error(t, prepareSplitMembership(view, task, source, false))
	require.Error(t, prepareSplitMembership(&viewpb.DataViewOfCollection{}, task, nil, true))
	view.Shards = append(view.Shards, &viewpb.DataViewOfShard{Vchannel: "a"})
	require.Error(t, prepareSplitMembership(view, task, nil, false))
}

func TestShardSplitIncomingTargetAndAdmission(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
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

	for _, step := range []struct {
		state                   datapb.ShardSplitTaskState
		allowIndex, allowImport bool
		segmentErr              error
	}{
		{datapb.ShardSplitTaskState_ShardSplitFencing, false, false, nil},
		{datapb.ShardSplitTaskState_ShardSplitActivating, true, false, merr.ErrDataIntegrity},
		{datapb.ShardSplitTaskState_ShardSplitCleaning, true, true, merr.ErrDataIntegrity},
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

func TestShardSplitIncomingTargetAcrossAbortAndReplay(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	abort := proto.CloneOf(task)
	abort.State = datapb.ShardSplitTaskState_ShardSplitAborting
	require.NoError(t, m.SaveShardSplitTask(ctx, task, abort))
	target, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
	require.NoError(t, err)
	require.Empty(t, target)
	require.NoError(t, m.AbortShardSplit(ctx, abort))
	require.NoError(t, m.CompleteDroppedShardSplit(ctx, abort.CollectionId, nil))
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
		{etcdpb.ShardState_ShardPreparingSplit, "a", merr.ErrServiceNotReady},
		{etcdpb.ShardState_ShardPreparingSplit, "old-target", nil},
		{etcdpb.ShardState_ShardFenced, "a", merr.ErrDataIntegrity},
		{etcdpb.ShardState_ShardRetired, "a", merr.ErrDataIntegrity},
	} {
		m.MetaStore.PutCollection(&CollectionInfo{ID: task.CollectionId, VChannelNames: []string{"s", "a"}, ShardInfos: []*etcdpb.CollectionShardInfo{{State: tc.state}, {}}})
		target, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", tc.target)
		require.ErrorIs(t, err, tc.wantErr, tc.state)
		require.Empty(t, target)
	}
}

func TestShardSplitPreflushRequiresPublishedCursorAndIgnoresLaterWrites(t *testing.T) {
	m, task := splitFixture(t)
	sealed := typeutil.NewSet[int64](31)
	old := proto.CloneOf(task)
	task.PreflushTimeTick = 61
	require.NoError(t, m.SaveShardSplitTask(t.Context(), old, task))
	_, err := m.PublishShardSplitPreflush(t.Context(), task, sealed)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	old = proto.CloneOf(task)
	task.PreflushTimeTick = 60
	require.NoError(t, m.SaveShardSplitTask(t.Context(), old, task))
	newer := NewSegmentInfo(&datapb.SegmentInfo{ID: 1001, CollectionID: 19, InsertChannel: "s", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Growing, StartPosition: &msgpb.MsgPosition{Timestamp: 61}, SplitTargetVchannel: "b"})
	require.NoError(t, m.AddSegment(t.Context(), newer))
	_, err = m.PublishShardSplitPreflush(t.Context(), task, sealed)
	require.NoError(t, err)
	// A captured growing segment is required even without a DataCoord start.
	require.True(t, InSplitPreflush(newer, 60, typeutil.NewSet[int64](1001)))
	require.False(t, InSplitPreflush(newer, 60, sealed))
	newer = NewSegmentInfo(proto.CloneOf(newer.SegmentInfo))
	newer.StartPosition = nil
	require.False(t, InSplitPreflush(newer, 60, sealed))
	require.True(t, InSplitPreflush(newer, 60, typeutil.NewSet[int64](1001)))
}

type faultInjectMetaKV struct {
	kv.MetaKv
	failCommitAfterWrite bool
	failCommitBefore     bool
	failLoadsRemaining   int
}

func (f *faultInjectMetaKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	if f.failCommitBefore {
		f.failCommitBefore = false
		return context.DeadlineExceeded
	}
	err := f.MetaKv.MultiSaveAndRemove(ctx, saves, removals, preds...)
	if err != nil {
		return err
	}
	if f.failCommitAfterWrite {
		f.failCommitAfterWrite = false
		return context.DeadlineExceeded
	}
	return nil
}

func (f *faultInjectMetaKV) Load(ctx context.Context, key string) (string, error) {
	if f.failLoadsRemaining > 0 {
		f.failLoadsRemaining--
		return "", context.DeadlineExceeded
	}
	return f.MetaKv.Load(ctx, key)
}

func TestAmbiguousAdoptionQuarantinesFlushAndReconciles(t *testing.T) {
	setupFence := func(t *testing.T) (*Meta, *catalogkv.Catalog, *faultInjectMetaKV, *datapb.ShardSplitTaskInfo) {
		ctx := t.Context()
		m, task := splitFixture(t)
		fence := proto.CloneOf(task)
		fence.State = datapb.ShardSplitTaskState_ShardSplitFencing
		fence.FenceTimeTick = 60
		require.NoError(t, m.SaveShardSplitTask(ctx, task, fence))
		require.NoError(t, m.UpdateChannelCheckpoint(ctx, "s", &msgpb.MsgPosition{ChannelName: "s", MsgID: []byte{1}, Timestamp: 60}))
		wal := mock_metastore.NewMockStreamingNodeCataLog(t)
		m.StreamingNodeCatalog = wal
		wal.EXPECT().GetVChannelBase(ctx, "s", "s").Return(&streamingpb.VChannelMeta{
			Split:                         &streamingpb.VChannelSplitState{SplitTaskId: fence.TaskId, FenceTimeTick: 60},
			TransformMaterializedTimeTick: 60,
		}, nil).Maybe()
		cat := m.Catalog.(*catalogkv.Catalog)
		faulty := &faultInjectMetaKV{MetaKv: cat.MetaKv}
		cat.MetaKv = faulty
		return m, cat, faulty, fence
	}

	t.Run("committed_ambiguously_quarantines_sibling_flush_then_reconciles", func(t *testing.T) {
		ctx := t.Context()
		m, cat, faulty, fence := setupFence(t)
		// Commit succeeds in etcd, then both the txn response and the
		// catalog's verification Load fail with a transport timeout.
		faulty.failCommitAfterWrite = true
		faulty.failLoadsRemaining = 1

		err := m.AdoptShardSplit(ctx, fence)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		// Concurrent flush on unaffected sibling shard u MUST be quarantined
		// so it cannot publish a diverging DataView lineage over stale memory.
		_, _, _, err = m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
			CollectionID: 19,
			Segments:     []dataview.LoadableSegment{{SegmentID: 99, PartitionID: 7, VChannel: "u", ManifestVersion: 1, TransformStartAfterTimetick: 60}},
		})
		require.ErrorIs(t, err, merr.ErrServiceNotReady)

		// Retry AdoptShardSplit with the stale Fencing task copy reconciles
		// memory to the committed Activating state, adopted view, and segments.
		require.NoError(t, m.AdoptShardSplit(ctx, fence))
		active, err := m.ActiveShardSplit(ctx, 19)
		require.NoError(t, err)
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitActivating, active.GetState())
		require.Equal(t, "a", m.Segments.GetSegment(31).GetInsertChannel())
		require.Equal(t, "b", m.Segments.GetSegment(32).GetInsertChannel())

		// After reconciliation, sibling shard u flush succeeds on top of the
		// adopted DataView, and restart recovers the unified view with a, b, u.
		uView, commitU, abortU, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
			CollectionID: 19,
			Segments:     []dataview.LoadableSegment{{SegmentID: 99, PartitionID: 7, VChannel: "u", ManifestVersion: 1, TransformStartAfterTimetick: 60}},
		})
		require.NoError(t, err)
		defer abortU()
		require.NoError(t, cat.SaveDataView(ctx, uView))
		commitU()

		recovered, err := dataview.RecoverManager(ctx, cat, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
		require.NoError(t, err)
		ref, err := recovered.Latest(ctx, 19)
		require.NoError(t, err)
		defer ref.Deref()
		var shards []string
		for _, sh := range ref.DataView().GetShards() {
			shards = append(shards, sh.GetVchannel())
		}
		require.ElementsMatch(t, []string{"a", "b", "u"}, shards)
	})

	t.Run("uncommitted_error_clears_quarantine_and_completes_on_retry", func(t *testing.T) {
		ctx := t.Context()
		m, _, faulty, fence := setupFence(t)
		faulty.failCommitBefore = true
		faulty.failLoadsRemaining = 1

		err := m.AdoptShardSplit(ctx, fence)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		_, _, _, err = m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
			CollectionID: 19,
			Segments:     []dataview.LoadableSegment{{SegmentID: 100, PartitionID: 7, VChannel: "u", ManifestVersion: 1, TransformStartAfterTimetick: 60}},
		})
		require.ErrorIs(t, err, merr.ErrServiceNotReady)

		// Retry sees etcd is still Fencing, clears pending quarantine, and commits.
		require.NoError(t, m.AdoptShardSplit(ctx, fence))
		active, err := m.ActiveShardSplit(ctx, 19)
		require.NoError(t, err)
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitActivating, active.GetState())
		_, _, abortU, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
			CollectionID: 19,
			Segments:     []dataview.LoadableSegment{{SegmentID: 100, PartitionID: 7, VChannel: "u", ManifestVersion: 1, TransformStartAfterTimetick: 60}},
		})
		require.NoError(t, err)
		abortU()
	})
}
