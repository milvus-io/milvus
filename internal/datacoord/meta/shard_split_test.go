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
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitFixture(t *testing.T) (*Meta, *datapb.ShardSplitTaskInfo) {
	ctx := t.Context()
	m, err := newMetaWithEtcd(t, fmt.Sprintf("unittest/split-draining/%d", time.Now().UnixNano()))
	require.NoError(t, err)
	cat := m.Catalog.(*catalogkv.Catalog)
	t.Cleanup(func() { require.NoError(t, cat.MetaKv.RemoveWithPrefix(context.Background(), "")) })
	m.DataViewManager = dataview.NewManager(cat, nil)
	_, err = m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 19, VChannels: []string{"s", "u"}, TransformStarts: map[string]uint64{"s": 20, "u": 20}})
	require.NoError(t, err)
	tsk := &datapb.ShardSplitTaskInfo{CollectionId: 19, TaskId: 90, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, State: datapb.ShardSplitTaskState_ShardSplitPrewarming}
	require.NoError(t, m.SaveShardSplitTask(ctx, nil, tsk))
	bases := []dataview.LoadableSegment{}
	for i, target := range []string{"a", "b"} {
		id := int64(i + 31)
		seg := &datapb.SegmentInfo{ID: id, CollectionID: 19, PartitionID: 7, InsertChannel: "s", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, SplitTargetVchannel: target, DataVersion: 2, TransformStartAfterTimetick: 45}
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(seg)))
		bases = append(bases, dataview.LoadableSegment{SegmentID: id, PartitionID: 7, VChannel: "s", ManifestVersion: 2, TransformStartAfterTimetick: 45})
	}
	v, commit, abort, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 19, Segments: bases, GrowingTransformStarts: map[string]uint64{"s": 50}})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, cat.Update(ctx, metastore.SaveDataView(v)))
	commit()
	return m, tsk
}

func TestShardSplitPrewarmSwitchDrainAndRetention(t *testing.T) {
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
		if ss := s.GetSplitSource(); ss != nil && ss.GetSwitchTimetick() == 0 {
			require.Equal(t, "s", ss.GetParentVchannel())
			require.EqualValues(t, 50, ss.GetGrowingStartAfterTimetick())
			warmed = append(warmed, s.GetPartitions()[0].GetSegmentIds()...)
		}
	}
	ref.Deref()
	require.ElementsMatch(t, []int64{31, 32}, warmed)

	// Switch view: removes S, promotes T1/T2 with SplitSource.SwitchTimetick = 60.
	activating := proto.CloneOf(task)
	activating.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, m.SaveShardSplitTask(ctx, task, activating))
	require.NoError(t, m.SwitchShardSplitView(ctx, activating, 60, 65))
	draining, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, draining.State)
	require.EqualValues(t, 60, draining.SwitchTimeTick)

	// DataViewRetention must still retain source S while SplitSource is anchored.
	retention := m.DataViewManager.DataViewRetention("s")
	require.Contains(t, retention, "s")

	// A tail segment flushed on S during Draining is remapped straight into target "a".
	tail := &datapb.SegmentInfo{ID: 33, CollectionID: 19, PartitionID: 7, InsertChannel: "s", SplitTargetVchannel: "a", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, DataVersion: 1, TransformStartAfterTimetick: 55}
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(tail)))
	flushView, commitFlush, abortFlush, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID:           19,
		GrowingTransformStarts: map[string]uint64{"s": 60},
		Segments:               []dataview.LoadableSegment{{SegmentID: 33, PartitionID: 7, VChannel: "s", SplitTargetVchannel: "a", ManifestVersion: 1, TransformStartAfterTimetick: 55}},
	})
	require.NoError(t, err)
	defer abortFlush()
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveDataView(flushView)))
	commitFlush()
	var shardA *viewpb.DataViewOfShard
	for _, sh := range flushView.GetShards() {
		require.NotEqual(t, "s", sh.GetVchannel())
		if sh.GetVchannel() == "a" {
			shardA = sh
		}
	}
	require.NotNil(t, shardA)
	require.Contains(t, shardA.GetPartitions()[0].GetSegmentIds(), int64(33))
	require.EqualValues(t, 60, shardA.GetSplitSource().GetGrowingStartAfterTimetick())

	// Switch readiness uses StreamingNode VChannelMeta (CheckpointTimeTick &
	// TransformMaterializedTimeTick >= 60) without requiring legacy DataCoord
	// UpdateChannelCheckpoint updates, while still rejecting dropped channel checkpoints.
	wal := mock_metastore.NewMockStreamingNodeCataLog(t)
	m.StreamingNodeCatalog = wal
	local := &streamingpb.VChannelMeta{
		Split:                         &streamingpb.VChannelSplitState{SplitTaskId: draining.TaskId, SwitchTimeTick: 60},
		CheckpointTimeTick:            59,
		TransformMaterializedTimeTick: 60,
	}
	wal.EXPECT().GetVChannelBase(ctx, "s", "s").Return(nil, merr.ErrServiceUnavailable).Once()
	ready, err := m.ShardSplitSwitchReady(ctx, draining)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.False(t, ready)

	wal.EXPECT().GetVChannelBase(ctx, "s", "s").Return(local, nil)
	ready, err = m.ShardSplitSwitchReady(ctx, draining)
	require.NoError(t, err)
	require.False(t, ready, "CheckpointTimeTick < SwitchTimeTick must block")

	local.CheckpointTimeTick = 60
	local.TransformMaterializedTimeTick = 59
	ready, err = m.ShardSplitSwitchReady(ctx, draining)
	require.NoError(t, err)
	require.False(t, ready, "TransformMaterializedTimeTick < SwitchTimeTick must block")

	local.TransformMaterializedTimeTick = 60
	ready, err = m.ShardSplitSwitchReady(ctx, draining)
	require.NoError(t, err)
	require.True(t, ready, "must succeed without DataCoord UpdateChannelCheckpoint")

	require.NoError(t, m.MarkChannelCheckpointDropped(ctx, "s"))
	ready, err = m.ShardSplitSwitchReady(ctx, draining)
	require.NoError(t, err)
	require.False(t, ready, "dropped channel checkpoint must reject readiness")

	// Empty-L0 fast local cursor advancement moves all source segments to 60.
	require.NoError(t, m.AdvanceSplitSourceTransformStart(ctx, draining))
	for _, id := range []int64{31, 32, 33} {
		require.EqualValues(t, 60, m.Segments.GetSegment(id).GetTransformStartAfterTimetick())
	}

	// FinishShardSplitDrain rewrites InsertChannel, clears SplitSource, and advances to RetiringSource.
	require.NoError(t, m.FinishShardSplitDrain(ctx, draining))
	retiring, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, retiring.State)
	require.Equal(t, "a", m.Segments.GetSegment(31).GetInsertChannel())
	require.Equal(t, "b", m.Segments.GetSegment(32).GetInsertChannel())
	require.Equal(t, "a", m.Segments.GetSegment(33).GetInsertChannel())
	require.Empty(t, m.Segments.GetSegment(31).GetSplitTargetVchannel())

	ref, err = m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	for _, sh := range ref.DataView().GetShards() {
		require.Nil(t, sh.GetSplitSource())
		if sh.GetVchannel() == "a" || sh.GetVchannel() == "b" {
			require.GreaterOrEqual(t, sh.GetCompactedTransformStartAfterTimetick(), uint64(60))
		}
	}
	ref.Deref()

	// Complete task -> GC frees older DataViews and S retention floor disappears.
	done := proto.CloneOf(retiring)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, m.SaveShardSplitTask(ctx, retiring, done))
	require.NoError(t, m.RecoverShardSplits(ctx))
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 19, 1))
	require.NotContains(t, m.DataViewManager.DataViewRetention("s"), "s")
}

func TestShardSplitMembershipRejectsInvalidInputs(t *testing.T) {
	task := &datapb.ShardSplitTaskInfo{SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 30}
	view := &viewpb.DataViewOfCollection{Shards: []*viewpb.DataViewOfShard{{Vchannel: "s", GrowingTransformStartAfterTimetick: 30, Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 7, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}, SegmentTransformStartAfterTimeticks: []uint64{20}}}}}}
	source := map[int64]*SegmentInfo{1: NewSegmentInfo(&datapb.SegmentInfo{ID: 1, SplitTargetVchannel: "unknown", TransformStartAfterTimetick: 30})}
	require.Error(t, prepareSplitMembership(view, task, nil, 0, 0))
	require.Error(t, prepareSplitMembership(view, task, source, 0, 0))
	require.Error(t, prepareSplitMembership(&viewpb.DataViewOfCollection{}, task, nil, 30, 35))
	view.Shards = append(view.Shards, &viewpb.DataViewOfShard{Vchannel: "a"})
	require.Error(t, prepareSplitMembership(view, task, nil, 0, 0))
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
	m, task := splitFixture(t)
	require.NoError(t, m.CompleteDroppedShardSplit(ctx, task.CollectionId))
	require.Empty(t, m.ActiveShardSplits())
	require.NoError(t, m.CheckShardSplitOperation(ctx, task.CollectionId, "DropPartition"))

	_, err := m.IncomingShardSplitTarget(ctx, task.CollectionId, "s", "a")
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
}

func (c *ambiguousSplitCatalog) SaveShardSplitTask(ctx context.Context, prev, next *datapb.ShardSplitTaskInfo, view *viewpb.DataViewOfCollection) error {
	err := c.Catalog.SaveShardSplitTask(ctx, prev, next, view)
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

func TestAmbiguousSwitchAndDrainReconcileAgainstConcurrentFlush(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	rawCat := m.Catalog.(*catalogkv.Catalog)
	wrapped := &ambiguousSplitCatalog{Catalog: rawCat}
	m.Catalog = wrapped

	activating := proto.CloneOf(task)
	activating.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, m.SaveShardSplitTask(ctx, task, activating))

	// 1. Ambiguous SwitchShardSplitView: commits in etcd, loses RPC + follow-up ActiveShardSplit read.
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	require.ErrorIs(t, m.SwitchShardSplitView(ctx, activating, 60, 65), context.DeadlineExceeded)

	// 2. Concurrent PrepareFlush runs BEFORE SwitchShardSplitView retries: quarantine must sync
	// the committed post-switch DataView from catalog and remap tail segment 33 onto "a".
	tail := &datapb.SegmentInfo{ID: 33, CollectionID: 19, PartitionID: 7, InsertChannel: "s", SplitTargetVchannel: "a", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, DataVersion: 1, TransformStartAfterTimetick: 55}
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(tail)))
	flushView, commitFlush, abortFlush, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID:           19,
		GrowingTransformStarts: map[string]uint64{"s": 60},
		Segments:               []dataview.LoadableSegment{{SegmentID: 33, PartitionID: 7, VChannel: "s", SplitTargetVchannel: "a", ManifestVersion: 1, TransformStartAfterTimetick: 55}},
	})
	require.NoError(t, err)
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveDataView(flushView)))
	commitFlush()
	abortFlush()

	// 3. Retry of SwitchShardSplitView with stale `activating` reconciles activeShardSplits
	// to Draining without overwriting the newer flushed DataView.
	require.NoError(t, m.SwitchShardSplitView(ctx, activating, 60, 65))
	draining, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, draining.GetState())
	switched, err := m.ShardSplitViewSwitched(ctx, draining)
	require.NoError(t, err)
	require.True(t, switched)

	// 4. Ambiguous FinishShardSplitDrain followed by retry also converges cleanly.
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	require.ErrorIs(t, m.FinishShardSplitDrain(ctx, draining), context.DeadlineExceeded)
	require.NoError(t, m.FinishShardSplitDrain(ctx, draining))
	retiring, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, retiring.GetState())
	ref, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	defer ref.Deref()
	for _, sh := range ref.DataView().GetShards() {
		require.Nil(t, sh.GetSplitSource())
		if sh.GetVchannel() == "a" {
			require.Contains(t, sh.GetPartitions()[0].GetSegmentIds(), int64(33))
		}
	}

	// 5. Quarantine forces ActiveShardSplit to reload persisted state after ambiguous SaveShardSplitTask failure.
	doneTask := proto.CloneOf(retiring)
	doneTask.State = datapb.ShardSplitTaskState_ShardSplitDone
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	require.ErrorIs(t, m.SaveShardSplitTask(ctx, retiring, doneTask), context.DeadlineExceeded)
	// Next ActiveShardSplit reloads from catalog and observes nil (Done cleared active pointer).
	afterReload, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Nil(t, afterReload)

	// 6. GetShardSplitTask point-loads terminal task; CompleteDroppedShardSplit sweeps collection prefix.
	terminal, err := m.GetShardSplitTask(ctx, 19, task.GetTaskId())
	require.NoError(t, err)
	require.NotNil(t, terminal)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDone, terminal.GetState())
	require.NoError(t, m.CompleteDroppedShardSplit(ctx, 19))
	swept, err := m.GetShardSplitTask(ctx, 19, task.GetTaskId())
	require.NoError(t, err)
	require.Nil(t, swept)
}
