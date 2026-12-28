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

package datacoord

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type errSplitTestWAL struct {
	splitTestWAL
	err error
}

func (w *errSplitTestWAL) GetVChannelBase(context.Context, string, string) (*streamingpb.VChannelMeta, error) {
	if w.err != nil {
		return nil, w.err
	}
	return w.base, nil
}

func TestShardSplitObserveSwitchAckPropagatesCatalogErrorAndNoReplicatedFallback(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	switching := proto.CloneOf(task)
	switching.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, switching))

	walCat := &errSplitTestWAL{
		splitTestWAL: splitTestWAL{base: &streamingpb.VChannelMeta{Vchannel: task.SourceVchannel}},
	}
	s.meta.StreamingNodeCatalog = walCat

	rawSwitch := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(task.TargetVchannels[0]).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    task.CollectionId,
			SplitTaskId:     task.TaskId,
			SourceVchannel:  task.SourceVchannel,
			TargetVchannels: task.TargetVchannels,
			SwitchTimeTick:  100,
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable()
	typedSwitch := message.MustAsMutableSwitchShardSplitMessageV2(rawSwitch)

	// 1. Catalog lookup error must propagate rather than falling back to header tick.
	walCat.err = errors.New("etcd timeout")
	require.ErrorContains(t, s.ObserveShardSplitAck(ctx, typedSwitch, 120), "etcd timeout")
	walCat.err = nil

	// 2. Replicated SwitchShardSplit must NOT fall back to primary header SwitchTimeTick when local is 0.
	imm := rawSwitch.WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(1))
	replMsg := message.MustAsMutableSwitchShardSplitMessageV2(message.MustNewReplicateMessage("primary", imm.IntoImmutableMessageProto()))
	err := s.ObserveShardSplitAck(ctx, replMsg, 120)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// 3. Once local VChannelMeta persists local SwitchTimeTick (different from primary header), use local tick.
	walCat.base = &streamingpb.VChannelMeta{
		Vchannel: task.SourceVchannel,
		Split:    &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, SwitchTimeTick: 110},
	}
	require.NoError(t, s.ObserveShardSplitAck(ctx, replMsg, 120))
	after, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, after.GetState())
	require.EqualValues(t, 110, after.GetSwitchTimeTick())
}

func TestShardSplitObservePrepareAckSkipsDroppedCollectionAndSupersedesLocalUnbroadcast(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()

	prepMsg := func(collID, taskID int64, src string, targets []string) message.BasicMessage {
		return message.MustAsMutablePrepareShardSplitMessageV2(message.NewPrepareShardSplitMessageBuilderV2().
			WithVChannel(src).
			WithHeader(&message.PrepareShardSplitMessageHeader{
				CollectionId:    collID,
				SplitTaskId:     taskID,
				SourceVchannel:  src,
				TargetVchannels: targets,
			}).
			WithBody(&message.PrepareShardSplitMessageBody{}).
			MustBuildMutable())
	}

	// 1. Missing collection: late PrepareShardSplit ACK must not resurrect a task.
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(99999, 50, "p0_99999v0", []string{"p2_99999v1", "p3_99999v2"}), 100))
	got, err := s.meta.ActiveShardSplit(ctx, 99999)
	require.NoError(t, err)
	require.Nil(t, got)

	// 2. Dropping collection: late PrepareShardSplit ACK must be ignored.
	dropping := &meta.CollectionInfo{
		ID: 44, Schema: readinessVectorSchema(), State: etcdpb.CollectionState_CollectionDropping,
		VChannelNames: []string{"p0_44v0"}, PChannelNames: []string{"p0"},
	}
	s.meta.AddCollection(dropping)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(44, 51, "p0_44v0", []string{"p2_44v1", "p3_44v2"}), 100))
	got, err = s.meta.ActiveShardSplit(ctx, 44)
	require.NoError(t, err)
	require.Nil(t, got)

	// 3. Local un-broadcast Planning/Preparing task from demoted primary is superseded by new primary's committed PrepareShardSplit.
	oldLocal := proto.CloneOf(task)
	oldLocal.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, oldLocal))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(task.CollectionId, task.TaskId+100, task.SourceVchannel, task.TargetVchannels), 200))
	got, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, task.TaskId+100, got.GetTaskId())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, got.GetState())

	// 4. Demotion while in Planning/Preparing cleans up local un-broadcast task.
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, task.CollectionId))
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, oldLocal))
	require.NoError(t, s.stepShardSplit(ctx, oldLocal, false, true))
	got, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestShardSplitPrewarmingGuardReChecksMixedSegmentAndCapabilities(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	prewarming := proto.CloneOf(task)
	prewarming.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, prewarming))

	// Simulate a mixed segment arriving right as the DDL broadcast guard is acquired (TOCTOU race).
	lockPatch := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		s.meta.Segments.SetSegment(901, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 901, CollectionID: task.CollectionId, PartitionID: 12,
			InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			TransformStartAfterTimetick: 10,
		}))
		return &noopBroadcastAPI{}, nil
	}).Build()
	defer lockPatch.UnPatch()

	require.NoError(t, s.stepShardSplit(ctx, prewarming, true, false))
	got, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, got.GetState())

	// Fail closed when session manager or splitQueryViews is nil.
	s.session = nil
	require.ErrorContains(t, s.checkSplitClusterCapabilities(ctx), "session manager is not initialized")
	s.SetSplitQueryViews(nil)
	ready, err := s.splitTargetsReady(ctx, prewarming)
	require.False(t, ready)
	require.ErrorContains(t, err, "query views are not initialized")

	// classifySplitDeferredReason distinguishes capability & permission from peer_unreachable.
	require.Equal(t, "capability_missing", classifySplitDeferredReason(errors.New("node querynode does not advertise shard split capability")))
	require.Equal(t, "permission_denied", classifySplitDeferredReason(errors.New("permission denied on standby")))
	require.Equal(t, "peer_unreachable", classifySplitDeferredReason(errors.New("standby s2 is unreachable")))
}

func TestShardSplitDrainIgnoresTargetImportAndPreconditionBlocksIt(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	views.loaded = false
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        77,
			CollectionID: task.CollectionId,
			Vchannels:    []string{task.TargetVchannels[0]},
			State:        internalpb.ImportJobState_Importing,
		},
	}
	require.NoError(t, s.importMeta.AddJob(ctx, job))

	// Target-only import blocks Prewarming/Precondition (via hasSplitImports)
	require.True(t, s.hasSplitImports(ctx, task))
	_, ready, err := s.LocalShardSplitPrecondition(ctx, task)
	require.NoError(t, err)
	require.False(t, ready)

	// Target-only import does NOT block drainSplitSource (only source imports block draining).
	require.False(t, s.hasSourceSplitImports(ctx, task))
}

func TestShardSplitCompactMixedSegmentsParallelBatchesAndSortedFloor(t *testing.T) {
	s, task, _, queue := splitFixture(t)
	ctx := t.Context()
	coll := s.meta.GetCollection(task.CollectionId)
	expected := policy.GetExpectedSegmentSize(s.indexMeta, coll.ID, coll.Schema)
	expansion := max(1.0, Params.DataCoordCfg.SegmentExpansionRate.GetAsFloat())
	wantPlanMaxSize := int64(float64(expected) * expansion)

	// 2 full sorted segments (~expected each, slightly over expected within expansion slack)
	// pair into a single 2*expected K-way merge-sort batch so T1 and T2 each get
	// ~1*expected sorted segment instead of half-sized 0.5*expected outputs; a 3rd
	// full sorted segment starts a separate batch (expected output capped at <= 2 maxSize segments).
	slightOver := expected + expected/20
	for _, id := range []int64{101, 102, 103} {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: task.CollectionId, PartitionID: 12,
			InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsSorted: true, NumOfRows: 1000,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: slightOver}}}},
		}))
	}
	// 2 tiny sorted segments append onto segment 103's batch (staying <= 2.5*expected)
	// while remaining isolated from unsorted segments below.
	for _, id := range []int64{104, 105} {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: task.CollectionId, PartitionID: 12,
			InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsSorted: true, NumOfRows: 10,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
		}))
	}
	// 29 large unsorted segments (~expected each) produce 14 full 2*expected pairs [200..227]
	// plus 1 tail [228]; together with full sorted pair [101, 102] and tail sorted [103, 104, 105]
	// (17 batches total), enqueue is capped at 16 in-flight jobs.
	for i := int64(200); i < 229; i++ {
		s.meta.Segments.SetSegment(i, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: i, CollectionID: task.CollectionId, PartitionID: 12,
			InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsSorted: false, NumOfRows: 1000,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: expected}}}},
		}))
	}
	var nextID int64 = 5000
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})

	done, err := s.compactMixedSourceSegments(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, maxInFlightHashSplitCompactionsPerSplit)
	// First sorted batch pairs [101, 102] (~2.1*expected -> <= 2 maxSize output segments) and seals immediately.
	require.Equal(t, []int64{101, 102}, queue.jobs[0].GetInputSegments())
	require.Equal(t, wantPlanMaxSize, queue.jobs[0].GetMaxSize())
	// Full 2*expected unsorted batches seal immediately as they fill ([200, 201], ...).
	require.Equal(t, []int64{200, 201}, queue.jobs[1].GetInputSegments())
	// Partial sorted tail batch [103, 104, 105] flushes at end without mixing unsorted segment 228.
	require.Equal(t, []int64{103, 104, 105}, queue.jobs[15].GetInputSegments())

	// Row-cap & oversized-byte ceiling & UseMergeSort=false fallback:
	// - When maxRows is set, packing stops before exceeding 2*maxRows;
	// - Two oversized 1.4*expected segments (> 2*1.25*expected together) stay in separate tasks;
	// - When UseMergeSort=false, sorted segments stay 1-by-1.
	origMaxRows := Params.DataCoordCfg.SegmentMaxRows.SwapTempValue("100")
	defer Params.DataCoordCfg.SegmentMaxRows.SwapTempValue(origMaxRows)
	origUseMerge := Params.DataNodeCfg.UseMergeSort.SwapTempValue("false")
	defer Params.DataNodeCfg.UseMergeSort.SwapTempValue(origUseMerge)

	s2, task2, _, queue2 := splitFixture(t)
	for _, seg := range s2.sourceSegments(ctx, task2) {
		s2.meta.Segments.DropSegment(seg.GetID())
	}
	s2.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})
	// Sorted 301 & 302 stay 1-by-1 when UseMergeSort=false.
	for _, id := range []int64{301, 302} {
		s2.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: task2.CollectionId, PartitionID: 12,
			InsertChannel: task2.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsSorted: true, NumOfRows: 20,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
		}))
	}
	// Unsorted 303 (120 rows) + 304 (200 rows) > 2*maxRows (200) -> flushes [303],
	// and 304 (== 2*maxRows) immediately seals [304].
	for _, tc := range []struct {
		id   int64
		rows int64
	}{{303, 120}, {304, 200}} {
		s2.meta.Segments.SetSegment(tc.id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: tc.id, CollectionID: task2.CollectionId, PartitionID: 12,
			InsertChannel: task2.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsSorted: false, NumOfRows: tc.rows,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
		}))
	}
	// Unsorted 305 & 306 each 1.4*expected -> sum 2.8*expected > 2.5*expected -> separate tasks.
	big := expected + (expected*2)/5
	for _, id := range []int64{305, 306} {
		s2.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: task2.CollectionId, PartitionID: 12,
			InsertChannel: task2.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsSorted: false, NumOfRows: 10,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: big}}}},
		}))
	}
	done2, err := s2.compactMixedSourceSegments(ctx, task2)
	require.NoError(t, err)
	require.False(t, done2)
	require.Len(t, queue2.jobs, 6)
	require.Equal(t, []int64{301}, queue2.jobs[0].GetInputSegments())
	require.Equal(t, []int64{302}, queue2.jobs[1].GetInputSegments())
	require.Equal(t, []int64{303}, queue2.jobs[2].GetInputSegments())
	require.Equal(t, []int64{304}, queue2.jobs[3].GetInputSegments())
	require.Equal(t, []int64{305}, queue2.jobs[4].GetInputSegments())
	require.Equal(t, []int64{306}, queue2.jobs[5].GetInputSegments())
}

func TestShardSplitPendingTransformBoundsAndQueryVChanPositionsDrainingRemap(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	draining := proto.CloneOf(task)
	draining.State = datapb.ShardSplitTaskState_ShardSplitDraining
	draining.SwitchTimeTick = 500
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, draining))

	// A flushed draining segment still carries InsertChannel == S and SplitTargetVchannel == T0.
	seg := &datapb.SegmentInfo{
		ID:                          777,
		CollectionID:                task.CollectionId,
		PartitionID:                 12,
		InsertChannel:               task.SourceVchannel,
		SplitTargetVchannel:         task.TargetVchannels[0],
		State:                       commonpb.SegmentState_Flushed,
		Level:                       datapb.SegmentLevel_L1,
		NumOfRows:                   10,
		Binlogs:                     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 10}}}},
		TransformStartAfterTimetick: 450,
	}
	s.meta.Segments.SetSegment(777, meta.NewSegmentInfo(seg))

	// 1. pendingTransformBounds remaps segment 777's pin from absent S to present T0.
	view := &viewpb.DataViewOfCollection{
		CollectionId: task.CollectionId,
		Shards: []*viewpb.DataViewOfShard{
			{Vchannel: task.TargetVchannels[0], GrowingTransformStartAfterTimetick: 600},
			{Vchannel: task.TargetVchannels[1], GrowingTransformStartAfterTimetick: 600},
		},
	}
	bounds, err := pendingTransformBounds(ctx, s.meta, nil, view)
	require.NoError(t, err)
	require.EqualValues(t, 450, bounds[task.TargetVchannels[0]])
	require.Zero(t, bounds[task.SourceVchannel])

	// 2. GetQueryVChanPositions for T0 includes draining source segment 777.
	s.ctx = ctx
	h := newServerHandler(s)
	vchan := h.GetQueryVChanPositions(&meta.ChannelMeta{
		Name:         task.TargetVchannels[0],
		CollectionID: task.CollectionId,
	})
	require.Contains(t, vchan.GetFlushedSegmentIds(), int64(777))
}

func TestShardSplitBroadcastPrepareReChecksPKIndex(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	preparing := proto.CloneOf(task)
	preparing.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, preparing))

	lockPatch := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
	defer lockPatch.UnPatch()

	c := s.meta.GetCollection(task.CollectionId)
	require.NoError(t, s.indexMeta.CreateIndex(ctx, &model.Index{
		CollectionID: c.ID,
		FieldID:      c.Schema.Fields[0].FieldID,
		IndexID:      809,
		IndexName:    "pk_kv_race",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}))
	err := s.broadcastShardSplit(ctx, preparing)
	require.ErrorContains(t, err, "primary key index")
}

func TestDemotedSecondaryInSwitchingRefreshesPrewarmAndReportsReady(t *testing.T) {
	ctx := t.Context()
	s, task, views, _ := splitFixture(t)
	views.loaded = true
	views.ready = true

	// Advance task to ShardSplitSwitching locally (as if former primary persisted
	// Switching right before CDC SwitchOver demoted it prior to WAL broadcast).
	switching := proto.CloneOf(task)
	switching.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, switching))

	// stepShardSplit on the demoted secondary refreshes prewarm DataView without
	// broadcasting SwitchShardSplit or rewinding forward-only task state.
	require.NoError(t, s.stepShardSplit(ctx, switching, false, true))

	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "new-primary", Pchannels: []string{"np0", "np1", "np2"}},
			{ClusterId: local, Pchannels: []string{"p0", "p1", "p2"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{
			SourceClusterId: "new-primary",
			TargetClusterId: local,
		}},
	}
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, nil).Build()
	defer topoPatch.UnPatch()
	capPatch := mockey.Mock((*Server).checkSplitClusterCapabilities).Return(nil).Build()
	defer capPatch.UnPatch()

	ver, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)
	rawReq, err := json.Marshal(shardSplitPeerProof{
		Topology:   ver,
		Collection: switching.GetCollectionId(),
		Task:       switching.GetTaskId(),
		Source:     switching.GetSourceVchannel(),
	})
	require.NoError(t, err)

	// shardSplitPeerReadiness on the demoted secondary accepts ShardSplitSwitching,
	// rechecks local preconditions, and reports Ready=true to the new primary.
	rawResp, err := s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(rawReq))
	require.NoError(t, err)
	var proof shardSplitPeerProof
	require.NoError(t, json.Unmarshal([]byte(rawResp), &proof))
	require.True(t, proof.Ready)
	require.True(t, proof.PrewarmReady)
	require.Zero(t, proof.Mixed)
}

func TestDrainingWaitsForSwitchedViewsBeforeClearingSplitSource(t *testing.T) {
	ctx := t.Context()
	s, task, views, _ := splitFixture(t)
	views.loaded = true
	views.ready = false

	draining := proto.CloneOf(task)
	draining.State = datapb.ShardSplitTaskState_ShardSplitDraining
	draining.SwitchTimeTick = 60
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, draining))
	require.NoError(t, s.meta.SwitchShardSplitView(ctx, draining, 60, 65))
	s.meta.StreamingNodeCatalog = &splitTestWAL{
		base: &streamingpb.VChannelMeta{
			Vchannel:                      draining.GetSourceVchannel(),
			State:                         streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
			CheckpointTimeTick:            70,
			TransformMaterializedTimeTick: 70,
			Split:                         &streamingpb.VChannelSplitState{SplitTaskId: draining.GetTaskId(), SwitchTimeTick: 60},
		},
	}

	// While target serving views have not applied V2 (ready=false), Draining must hold
	// and keep SplitSource intact rather than jumping ahead to V3.
	require.NoError(t, s.stepShardSplit(ctx, draining, true, false))
	cur, err := s.meta.ActiveShardSplit(ctx, draining.GetCollectionId())
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, cur.GetState())

	// Once V2 serving views report Up (ready=true), Draining completes and moves to RetiringSource.
	views.ready = true
	require.NoError(t, s.stepShardSplit(ctx, draining, true, false))
	cur, err = s.meta.ActiveShardSplit(ctx, draining.GetCollectionId())
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, cur.GetState())
}
