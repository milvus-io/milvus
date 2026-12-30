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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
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
	var prewarmTargets []string
	var sourceSegs []int64
	for _, s := range ref.DataView().GetShards() {
		if s.GetVchannel() == "s" {
			sourceSegs = append(sourceSegs, s.GetPartitions()[0].GetSegmentIds()...)
		}
		if ss := s.GetSplitSource(); ss != nil && ss.GetSwitchTimetick() == 0 {
			require.Equal(t, "s", ss.GetParentVchannel())
			require.EqualValues(t, 50, ss.GetGrowingStartAfterTimetick())
			require.Empty(t, s.GetPartitions(), "growing-only prewarm standby target must carry 0 sealed segments")
			prewarmTargets = append(prewarmTargets, s.GetVchannel())
		}
	}
	ref.Deref()
	require.ElementsMatch(t, []string{"a", "b"}, prewarmTargets)
	require.ElementsMatch(t, []int64{31, 32}, sourceSegs)

	// Switch view: removes S, promotes T1/T2 with SplitSource.SwitchTimetick = 60 and projected segments [31, 32].
	activating := proto.CloneOf(task)
	activating.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, m.SaveShardSplitTask(ctx, task, activating))
	switched, err := m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.NoError(t, err)
	require.True(t, switched)
	switchedRef, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	var switchedSegs []int64
	for _, s := range switchedRef.DataView().GetShards() {
		require.NotEqual(t, "s", s.GetVchannel())
		if s.GetVchannel() == "a" || s.GetVchannel() == "b" {
			switchedSegs = append(switchedSegs, s.GetPartitions()[0].GetSegmentIds()...)
		}
	}
	switchedRef.Deref()
	require.ElementsMatch(t, []int64{31, 32}, switchedSegs)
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

	// TryFinishShardSplitDrain rewrites InsertChannel, advances TransformStartAfterTimetick to 60,
	// clears SplitSource, and advances to RetiringSource.
	drained, err := m.TryFinishShardSplitDrain(ctx, draining)
	require.NoError(t, err)
	require.True(t, drained)
	for _, id := range []int64{31, 32, 33} {
		require.EqualValues(t, 60, m.Segments.GetSegment(id).GetTransformStartAfterTimetick())
	}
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
	source := map[int64]*SegmentInfo{1: NewSegmentInfo(&datapb.SegmentInfo{ID: 1, State: commonpb.SegmentState_Flushed, SplitTargetVchannel: "unknown", TransformStartAfterTimetick: 30})}
	lookup := func(m map[int64]*SegmentInfo) func(int64) *SegmentInfo {
		return func(id int64) *SegmentInfo { return m[id] }
	}
	require.Error(t, prepareSplitMembership(proto.CloneOf(view), task, nil, 30, 35))
	require.Error(t, prepareSplitMembership(proto.CloneOf(view), task, lookup(source), 30, 35))
	require.Error(t, prepareSplitMembership(&viewpb.DataViewOfCollection{}, task, nil, 30, 35))
	view.Shards = append(view.Shards, &viewpb.DataViewOfShard{Vchannel: "a"})
	require.Error(t, prepareSplitMembership(proto.CloneOf(view), task, nil, 0, 0))
	require.Error(t, prepareSplitMembership(proto.CloneOf(view), task, nil, 30, 35))
}

func TestShardSplitManifestVersionRefreshAndPartitionStatsZero(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	mp := func(id, ver int64) string {
		return packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/19/7/%d", id), ver)
	}

	// Set PartitionStatsVersion on source DataView partition to ensure prewarm/switch do NOT copy it,
	// and advance Segment 31's ManifestPath in SegmentMeta from v2 -> v5 (and TransformStart 45 -> 48)
	// before PublishShardSplitPrewarm runs.
	_, next, commit, abort, _, err := m.DataViewManager.BeginSplitViewUpdate(ctx, 19)
	require.NoError(t, err)
	for _, sh := range next.GetShards() {
		if sh.GetVchannel() == "s" && len(sh.GetPartitions()) > 0 {
			sh.Partitions[0].PartitionStatsVersion = 999
		}
	}
	require.NoError(t, commit())
	abort()

	s31 := m.Segments.GetSegment(31).Clone()
	s31.ManifestPath = mp(31, 5)
	s31.TransformStartAfterTimetick = 48
	require.NoError(t, m.Catalog.Update(ctx, metastore.UpdateSegment(s31.SegmentInfo)))
	m.Segments.PublishSegments([]*SegmentInfo{s31})

	// Growing-only prewarm adds empty-partition T1/T2 without copying sealed segments or PartitionStatsVersion.
	_, err = m.PublishShardSplitPrewarm(ctx, task)
	require.NoError(t, err)
	ref, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	for _, sh := range ref.DataView().GetShards() {
		if sh.GetVchannel() == "a" || sh.GetVchannel() == "b" {
			require.Empty(t, sh.GetPartitions())
		}
	}
	ref.Deref()

	// Switch to Draining: malformed ManifestPath, negative manifest version, and regressing manifest version (v1 < stored v2) must fail cleanly.
	activating := proto.CloneOf(task)
	activating.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, m.SaveShardSplitTask(ctx, task, activating))

	s32Corrupt := m.Segments.GetSegment(32).Clone()
	s32Corrupt.ManifestPath = "not-a-valid-manifest-json"
	m.Segments.PublishSegments([]*SegmentInfo{s32Corrupt})
	_, err = m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.ErrorIs(t, err, merr.ErrStorage)

	s32Neg := m.Segments.GetSegment(32).Clone()
	s32Neg.ManifestPath = mp(32, -1)
	m.Segments.PublishSegments([]*SegmentInfo{s32Neg})
	_, err = m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	s32Bad := m.Segments.GetSegment(32).Clone()
	s32Bad.ManifestPath = mp(32, 1)
	m.Segments.PublishSegments([]*SegmentInfo{s32Bad})
	_, err = m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	// Restore s32 with empty ManifestPath (keeps stored version 2).
	s32 := s32Bad.Clone()
	s32.ManifestPath = ""
	m.Segments.PublishSegments([]*SegmentInfo{s32})

	switched, err := m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.NoError(t, err)
	require.True(t, switched)
	ref, err = m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	for _, sh := range ref.DataView().GetShards() {
		if sh.GetVchannel() == "a" {
			require.Zero(t, sh.GetPartitions()[0].GetPartitionStatsVersion())
			require.Equal(t, []int64{5}, sh.GetPartitions()[0].GetSegmentManifestVersions())
			require.Equal(t, []uint64{48}, sh.GetPartitions()[0].GetSegmentTransformStartAfterTimeticks())
		}
		if sh.GetVchannel() == "b" {
			require.Zero(t, sh.GetPartitions()[0].GetPartitionStatsVersion())
			require.Equal(t, []int64{2}, sh.GetPartitions()[0].GetSegmentManifestVersions())
		}
	}
	ref.Deref()

	// Then simulate L0 delete compaction bumping Segment 31's manifest to v9
	// in SegmentMeta before async RecomputeDataView drains, and verify TryFinishShardSplitDrain
	// publishes v9 immediately alongside SplitSource=nil!
	draining, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)

	// Exercise idempotent post-switch prepareSplitMembership replay (source == nil, switching == true).
	switchedRef, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	switchedClone := proto.CloneOf(switchedRef.DataView())
	switchedRef.Deref()
	s31v7 := m.Segments.GetSegment(31).Clone()
	s31v7.ManifestPath = mp(31, 7)
	m.Segments.PublishSegments([]*SegmentInfo{s31v7})
	require.ErrorIs(t, prepareSplitMembership(proto.CloneOf(switchedClone), draining, nil, 60, 65), merr.ErrServiceNotReady)
	require.NoError(t, prepareSplitMembership(switchedClone, draining, m.Segments.GetSegment, 60, 65))
	for _, sh := range switchedClone.GetShards() {
		if sh.GetVchannel() == "a" {
			require.Equal(t, []int64{7}, sh.GetPartitions()[0].GetSegmentManifestVersions())
		}
	}

	// Unhealthy/dropped published target segment, invalid SplitTargetVchannel on draining segment,
	// or corrupt ManifestPath on published target segment block TryFinishShardSplitDrain cleanly.
	s31BadTarget := m.Segments.GetSegment(31).Clone()
	s31BadTarget.SplitTargetVchannel = "not-a-target"
	m.Segments.PublishSegments([]*SegmentInfo{s31BadTarget})
	_, err = m.TryFinishShardSplitDrain(ctx, draining)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	s31FixTarget := s31BadTarget.Clone()
	s31FixTarget.SplitTargetVchannel = "a"
	m.Segments.PublishSegments([]*SegmentInfo{s31FixTarget})

	s32Dropped := m.Segments.GetSegment(32).Clone()
	s32Dropped.State = commonpb.SegmentState_Dropped
	m.Segments.PublishSegments([]*SegmentInfo{s32Dropped})
	_, err = m.TryFinishShardSplitDrain(ctx, draining)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	s32CorruptDrain := s32.Clone()
	s32CorruptDrain.ManifestPath = "corrupt-manifest"
	m.Segments.PublishSegments([]*SegmentInfo{s32CorruptDrain})
	_, err = m.TryFinishShardSplitDrain(ctx, draining)
	require.ErrorIs(t, err, merr.ErrStorage)
	m.Segments.PublishSegments([]*SegmentInfo{s32})

	s31v9 := m.Segments.GetSegment(31).Clone()
	s31v9.ManifestPath = mp(31, 9)
	require.NoError(t, m.Catalog.Update(ctx, metastore.UpdateSegment(s31v9.SegmentInfo)))
	m.Segments.PublishSegments([]*SegmentInfo{s31v9})

	changed, err := m.TryFinishShardSplitDrain(ctx, draining)
	require.NoError(t, err)
	require.True(t, changed)
	// Evict in-memory activeShardSplits entry so priorSplitTaskForTransitionLocked exercises catalog fallback,
	// and verify idempotent retry with stale draining still returns changed == false.
	m.activeShardSplits.Delete(int64(19))
	changedAgain, err := m.TryFinishShardSplitDrain(ctx, draining)
	require.NoError(t, err)
	require.False(t, changedAgain)

	ref, err = m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	defer ref.Deref()
	for _, sh := range ref.DataView().GetShards() {
		if sh.GetVchannel() == "a" {
			require.Nil(t, sh.GetSplitSource())
			require.Equal(t, []int64{9}, sh.GetPartitions()[0].GetSegmentManifestVersions())
		}
	}

	// Exercise terminal GetShardSplitTask fallback in priorSplitTaskForTransitionLocked after ShardSplitDone.
	retiring, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	done := proto.CloneOf(retiring)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	doneChanged, err := m.TrySaveShardSplitTask(ctx, retiring, done)
	require.NoError(t, err)
	require.True(t, doneChanged)
	doneReplay, err := m.TrySaveShardSplitTask(ctx, retiring, done)
	require.NoError(t, err)
	require.False(t, doneReplay)

	// Guard checks for TryDropUnbroadcastShardSplit on nil/non-unbroadcast states and non-ShardSplitCatalog Meta.
	droppedNil, err := m.TryDropUnbroadcastShardSplit(ctx, nil)
	require.NoError(t, err)
	require.False(t, droppedNil)
	droppedDraining, err := m.TryDropUnbroadcastShardSplit(ctx, draining)
	require.NoError(t, err)
	require.False(t, droppedDraining)

	unimplMeta := &Meta{}
	_, err = unimplMeta.TrySaveShardSplitTask(ctx, nil, task)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	_, err = unimplMeta.TrySwitchShardSplitView(ctx, task, 60, 65)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	_, err = unimplMeta.TryFinishShardSplitDrain(ctx, draining)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	_, err = unimplMeta.TryDropUnbroadcastShardSplit(ctx, &datapb.ShardSplitTaskInfo{CollectionId: 19, TaskId: 1, State: datapb.ShardSplitTaskState_ShardSplitPreparing})
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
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

	// 1. Ambiguous TrySwitchShardSplitView: commits in etcd, loses RPC + follow-up ActiveShardSplit read.
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	_, err := m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// 2. Concurrent PrepareFlush runs BEFORE TrySwitchShardSplitView retries: quarantine must sync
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

	// 3. Retry of TrySwitchShardSplitView with stale `activating` reconciles activeShardSplits
	// to Draining without overwriting the newer flushed DataView.
	_, err = m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.NoError(t, err)
	draining, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, draining.GetState())
	switched, err := m.ShardSplitViewSwitched(ctx, draining)
	require.NoError(t, err)
	require.True(t, switched)

	// 4. Ambiguous TryFinishShardSplitDrain followed by retry also converges cleanly.
	wrapped.failSaveOnce = true
	wrapped.failActiveOnce = true
	_, err = m.TryFinishShardSplitDrain(ctx, draining)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = m.TryFinishShardSplitDrain(ctx, draining)
	require.NoError(t, err)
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
	droppedID, err := m.CompleteDroppedShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Zero(t, droppedID)
	swept, err := m.GetShardSplitTask(ctx, 19, task.GetTaskId())
	require.NoError(t, err)
	require.Nil(t, swept)
}

func TestHasActiveOrHistoricalShardSplitAndOrdinaryL0Block(t *testing.T) {
	m := NewEmptyTestMeta()
	require.False(t, m.HasActiveOrHistoricalShardSplit(10))

	m.activeShardSplits.Store(int64(10), &datapb.ShardSplitTaskInfo{CollectionId: 10, TaskId: 1})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	m.activeShardSplits.Delete(int64(10))

	m.quarantinedShardSplits.Store(int64(10), struct{}{})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))
	m.quarantinedShardSplits.Delete(int64(10))

	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, ShardModulus: 2})
	require.True(t, m.HasActiveOrHistoricalShardSplit(10))

	require.False(t, IsSplitOrdinaryL0Blocked(nil, "s"))
	task := &datapb.ShardSplitTaskInfo{
		SourceVchannel:  "s",
		TargetVchannels: []string{"t1", "t2"},
		State:           datapb.ShardSplitTaskState_ShardSplitPrewarming,
	}
	require.False(t, IsSplitOrdinaryL0Blocked(task, "s"))
	require.False(t, IsSplitOrdinaryL0Blocked(task, "t1"))

	for _, st := range []datapb.ShardSplitTaskState{
		datapb.ShardSplitTaskState_ShardSplitSwitching,
		datapb.ShardSplitTaskState_ShardSplitDraining,
	} {
		task.State = st
		require.True(t, IsSplitOrdinaryL0Blocked(task, "s"))
		require.True(t, IsSplitOrdinaryL0Blocked(task, "t1"))
		require.True(t, IsSplitOrdinaryL0Blocked(task, "t2"))
		require.False(t, IsSplitOrdinaryL0Blocked(task, "other"))
	}

	task.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	require.True(t, IsSplitOrdinaryL0Blocked(task, "s"))
	require.False(t, IsSplitOrdinaryL0Blocked(task, "t1"))
}
