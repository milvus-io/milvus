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
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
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

	// 1. Catalog lookup error in ResolveShardSplitSwitchTimeTick must propagate rather than falling back to header tick.
	walCat.err = errors.New("etcd timeout")
	_, err := s.ResolveShardSplitSwitchTimeTick(ctx, task.TaskId, task.SourceVchannel)
	require.ErrorContains(t, err, "etcd timeout")
	walCat.err = nil

	// 2. When local SwitchTimeTick is unavailable (0), ObserveShardSplitAck rejects with ErrServiceNotReady.
	imm := rawSwitch.WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(1))
	replMsg := message.MustAsMutableSwitchShardSplitMessageV2(message.MustNewReplicateMessage("primary", imm.IntoImmutableMessageProto()))
	localTick, err := s.ResolveShardSplitSwitchTimeTick(ctx, task.TaskId, task.SourceVchannel)
	require.NoError(t, err)
	require.Zero(t, localTick)
	err = s.ObserveShardSplitAck(ctx, replMsg, localTick, 120)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// 3. Once local VChannelMeta persists local SwitchTimeTick (different from primary header), use local tick.
	walCat.base = &streamingpb.VChannelMeta{
		Vchannel: task.SourceVchannel,
		Split:    &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, SwitchTimeTick: 110},
	}
	localTick, err = s.ResolveShardSplitSwitchTimeTick(ctx, task.TaskId, task.SourceVchannel)
	require.NoError(t, err)
	require.EqualValues(t, 110, localTick)
	require.NoError(t, s.ObserveShardSplitAck(ctx, replMsg, localTick, 120))
	after, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, after.GetState())
	require.EqualValues(t, 110, after.GetSwitchTimeTick())
	_ = typedSwitch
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
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(99999, 50, "p0_99999v0", []string{"p2_99999v1", "p3_99999v2"}), 0, 100))
	got, err := s.meta.ActiveShardSplit(ctx, 99999)
	require.NoError(t, err)
	require.Nil(t, got)

	// 2. Dropping collection: late PrepareShardSplit ACK must be ignored.
	dropping := &meta.CollectionInfo{
		ID: 44, Schema: readinessVectorSchema(), State: etcdpb.CollectionState_CollectionDropping,
		VChannelNames: []string{"p0_44v0"}, PChannelNames: []string{"p0"},
	}
	s.meta.AddCollection(dropping)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(44, 51, "p0_44v0", []string{"p2_44v1", "p3_44v2"}), 0, 100))
	got, err = s.meta.ActiveShardSplit(ctx, 44)
	require.NoError(t, err)
	require.Nil(t, got)

	// 3. [A-H2] Replayed PrepareShardSplit for an already-Done task #1 while a new
	// Preparing task #2 is active must NOT drop task #2 and must return nil.
	doneOld := proto.CloneOf(task)
	doneOld.TaskId = task.TaskId + 50
	doneOld.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, doneOld))
	doneFinal := proto.CloneOf(doneOld)
	doneFinal.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, doneOld, doneFinal))

	livePreparing := proto.CloneOf(task)
	livePreparing.TaskId = task.TaskId + 60
	livePreparing.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, livePreparing))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(task.CollectionId, doneOld.TaskId, task.SourceVchannel, task.TargetVchannels), 0, 150))
	got, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, livePreparing.TaskId, got.GetTaskId())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreparing, got.GetState())

	// 4. Local un-broadcast Preparing task from demoted primary is superseded by new primary's committed PrepareShardSplit.
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepMsg(task.CollectionId, task.TaskId+100, task.SourceVchannel, task.TargetVchannels), 0, 200))
	got, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, task.TaskId+100, got.GetTaskId())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, got.GetState())

	// 5. Demotion while in Preparing cleans up local un-broadcast task.
	oldLocal := proto.CloneOf(task)
	oldLocal.State = datapb.ShardSplitTaskState_ShardSplitPreparing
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
	ready, err := s.ensureSplitPrewarm(ctx, prewarming, false)
	require.False(t, ready)
	require.ErrorContains(t, err, "query views are not initialized")
	_, err = s.ensureSplitPrewarm(ctx, prewarming, true)
	require.ErrorContains(t, err, "query views are not initialized")

	// Demotion in ShardSplitPreparing drops local unbroadcast Preparing task.
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, task.CollectionId))
	preparing := proto.CloneOf(task)
	preparing.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, preparing))
	require.NoError(t, s.stepShardSplit(ctx, preparing, false, true))
	afterDrop, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, afterDrop)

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
	// [M1] Unbroadcast Preparing task whose targets are not yet in c.VChannelNames
	// is dropped cleanly (returning nil) on permanent pre-broadcast admission failure.
	require.NoError(t, s.broadcastShardSplit(ctx, preparing))
	active, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// Also verify unbroadcast Preparing drop when collection becomes ineligible, missing, dropping, or has invalid source routing.
	require.NoError(t, s.indexMeta.MarkIndexAsDeleted(ctx, c.ID, []int64{809}))
	splitConfig(t, &Params.ProxyCfg.PKUpdateEnabled, "true")
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, preparing))
	require.NoError(t, s.broadcastShardSplit(ctx, preparing))
	active, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)
	splitConfig(t, &Params.ProxyCfg.PKUpdateEnabled, "false")

	// StartBroadcastWithCollectionID returning ErrCollectionNotFound before lock drops unbroadcast Preparing task.
	lockPatch.UnPatch()
	notFoundLockPatch := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(nil, merr.WrapErrCollectionNotFound(task.CollectionId)).Build()
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, preparing))
	require.NoError(t, s.broadcastShardSplit(ctx, preparing))
	active, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)
	notFoundLockPatch.UnPatch()
	lockPatch = mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
	defer lockPatch.UnPatch()

	// Missing collection inside lock (GetCollectionOrNotFound -> ErrCollectionNotFound) drops unbroadcast Preparing task.
	missingCollTask := proto.CloneOf(preparing)
	missingCollTask.CollectionId = 987654
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, missingCollTask))
	require.NoError(t, s.broadcastShardSplit(ctx, missingCollTask))
	active, err = s.meta.ActiveShardSplit(ctx, missingCollTask.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// Dropping collection (!c.IsCreated()) inside lock drops unbroadcast Preparing task.
	droppingColl := *c
	droppingColl.State = etcdpb.CollectionState_CollectionDropping
	s.meta.AddCollection(&droppingColl)
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, preparing))
	require.NoError(t, s.broadcastShardSplit(ctx, preparing))
	active, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)
	s.meta.AddCollection(c)

	// Invalid splitRoutingImage on unbroadcast Preparing task (e.g. non-existent SourceVchannel) drops task.
	badRouteTask := proto.CloneOf(preparing)
	badRouteTask.SourceVchannel = "p9_31v9"
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, badRouteTask))
	require.NoError(t, s.broadcastShardSplit(ctx, badRouteTask))
	active, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)

	// When targets are already present in c.VChannelNames (Prepare already committed on WAL),
	// broadcastShardSplit must NOT drop the task.
	pair := [2]string{preparing.TargetVchannels[0], preparing.TargetVchannels[1]}
	vcs, pcs, infos, mod, _, err := routing.ApplyPrepare(c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus, preparing.SourceVchannel, pair)
	require.NoError(t, err)
	preparedColl := *c
	preparedColl.VChannelNames = vcs
	preparedColl.PChannelNames = pcs
	preparedColl.ShardInfos = infos
	preparedColl.ShardModulus = mod
	s.meta.AddCollection(&preparedColl)
	require.NoError(t, s.indexMeta.CreateIndex(ctx, &model.Index{
		CollectionID: c.ID,
		FieldID:      c.Schema.Fields[0].FieldID,
		IndexID:      810,
		IndexName:    "pk_kv_after_prepare",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}))
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, preparing))
	require.ErrorContains(t, s.broadcastShardSplit(ctx, preparing), "primary key index")
	active, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NotNil(t, active)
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
	_, err := s.meta.TrySwitchShardSplitView(ctx, draining, 60, 65)
	require.NoError(t, err)
	s.meta.StreamingNodeCatalog = &splitTestWAL{
		base: &streamingpb.VChannelMeta{
			Vchannel:                      draining.GetSourceVchannel(),
			State:                         streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
			CheckpointTimeTick:            70,
			TransformMaterializedTimeTick: 70,
			Split:                         &streamingpb.VChannelSplitState{SplitTaskId: draining.GetTaskId(), SwitchTimeTick: 60},
		},
	}

	// [Prewarm Order Requirement] While target serving views have not become Up (ready=false),
	// Draining must hold without calling ReleaseSplitShard(S) so T1/T2 can zero-copy adopt S's
	// sealed columns/indexes on QN before S is released.
	require.NoError(t, s.stepShardSplit(ctx, draining, true, false))
	require.Empty(t, views.released, "must not release source S before T1/T2 become Up")
	cur, err := s.meta.ActiveShardSplit(ctx, draining.GetCollectionId())
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, cur.GetState())

	// Once V2 serving views report Up (ready=true), Draining releases S and moves to RetiringSource.
	views.ready = true
	require.NoError(t, s.stepShardSplit(ctx, draining, true, false))
	require.Equal(t, []string{draining.GetSourceVchannel()}, views.released)
	cur, err = s.meta.ActiveShardSplit(ctx, draining.GetCollectionId())
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, cur.GetState())
}

type recordedSplitViewCheck struct {
	targets []string
	version qviews.DataVersion
	prewarm bool
}

type stagedSplitViews struct {
	loaded        bool
	sourceUp      qviews.DataVersion
	prewarmReady  bool
	switchedReady bool
	checks        []recordedSplitViewCheck
}

func (v *stagedSplitViews) SplitCollectionLoaded(int64) bool { return v.loaded }
func (v *stagedSplitViews) SplitViewsReady(_ int64, targets []string, required qviews.DataVersion, prewarm bool) bool {
	v.checks = append(v.checks, recordedSplitViewCheck{targets: slices.Clone(targets), version: required, prewarm: prewarm})
	if prewarm {
		return v.prewarmReady
	}
	if required != (qviews.DataVersion{}) {
		return v.sourceUp != (qviews.DataVersion{}) && v.sourceUp.GTE(required)
	}
	return v.switchedReady
}
func (v *stagedSplitViews) ReleaseSplitShard(context.Context, int64, string) error { return nil }

func TestStage1CompactingGatesOnSourcePureDataViewAndGrowingOnlyPrewarm(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	views := &stagedSplitViews{loaded: true}
	s.SetSplitQueryViews(views)
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
	defer lock.UnPatch()

	// Seed an initial pure segment 10 on source S and publish it to S's DataView (dvPure1).
	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: task.CollectionId, PartitionID: 12,
		InsertChannel: task.SourceVchannel, SplitTargetVchannel: task.TargetVchannels[0],
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 10,
	})))
	initView, commit, abort, err := s.meta.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID:           task.CollectionId,
		GrowingTransformStarts: map[string]uint64{task.SourceVchannel: 12},
		Segments: []dataview.LoadableSegment{{
			SegmentID: 10, PartitionID: 12, VChannel: task.SourceVchannel,
			SplitTargetVchannel: task.TargetVchannels[0], ManifestVersion: 1, TransformStartAfterTimetick: 10,
		}},
	})
	require.NoError(t, err)
	require.NoError(t, s.meta.Catalog.Update(ctx, metastore.SaveDataView(initView)))
	commit()
	abort()
	dvPure1 := qviews.FromProtoDataVersion(initView.GetDataVersion())

	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, compacting))

	// Stage 1: Compacting waits for S to reach dvPure1 before entering Prewarming.
	require.NoError(t, s.stepShardSplit(ctx, compacting, true, false))
	cur, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, cur.GetState())
	require.Len(t, views.checks, 1)
	require.Equal(t, recordedSplitViewCheck{targets: []string{task.SourceVchannel}, version: dvPure1, prewarm: false}, views.checks[0])

	// Once S is Up at dvPure1, Compacting advances to Prewarming.
	views.sourceUp = dvPure1
	require.NoError(t, s.stepShardSplit(ctx, compacting, true, false))
	prewarming, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, prewarming.GetState())

	// Stage 2: Prewarming publishes growing-only T1/T2 (0 sealed segments) once and checks
	// SplitViewsReady(T1/T2, DataVersion{}, prewarm=true) without chasing source flushes.
	holdJob := bulkimport.NewJob(&datapb.ImportJob{
		JobID:        901,
		CollectionID: task.CollectionId,
		Vchannels:    []string{task.SourceVchannel},
		State:        internalpb.ImportJobState_Importing,
	})
	require.NoError(t, s.importMeta.AddJob(ctx, holdJob))

	views.checks = nil
	require.NoError(t, s.stepShardSplit(ctx, prewarming, true, false))
	require.Len(t, views.checks, 1)
	require.Equal(t, recordedSplitViewCheck{targets: task.TargetVchannels, version: qviews.DataVersion{}, prewarm: true}, views.checks[0])

	ref1, err := s.meta.DataViewManager.Latest(ctx, task.CollectionId)
	require.NoError(t, err)
	for _, sh := range ref1.DataView().GetShards() {
		if slices.Contains(task.TargetVchannels, sh.GetVchannel()) {
			require.Empty(t, sh.GetPartitions(), "growing-only prewarm standby target must have 0 sealed segments")
		}
	}
	ref1.Deref()

	// Subsequent pure source flush does NOT re-publish prewarm DataView or bump CompactVersion again.
	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 88, CollectionID: task.CollectionId, PartitionID: 12,
		InsertChannel: task.SourceVchannel, SplitTargetVchannel: task.TargetVchannels[0],
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 10,
	})))
	flushed, commit, abort, err := s.meta.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID:           task.CollectionId,
		GrowingTransformStarts: map[string]uint64{task.SourceVchannel: 15},
		Segments: []dataview.LoadableSegment{{
			SegmentID: 88, PartitionID: 12, VChannel: task.SourceVchannel,
			SplitTargetVchannel: task.TargetVchannels[0], ManifestVersion: 1, TransformStartAfterTimetick: 10,
		}},
	})
	require.NoError(t, err)
	require.NoError(t, s.meta.Catalog.Update(ctx, metastore.SaveDataView(flushed)))
	commit()
	abort()

	views.prewarmReady = true
	require.NoError(t, s.stepShardSplit(ctx, prewarming, true, false))
	refAfterFlush, err := s.meta.DataViewManager.Latest(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, qviews.FromProtoDataVersion(flushed.GetDataVersion()), qviews.FromProtoDataVersion(refAfterFlush.Version()),
		"ensureSplitPrewarm must not re-publish once T1/T2 standby shards exist")
	refAfterFlush.Deref()

	// Bounce-back: a pre-Prepare import publishes mixed segment 20 on S -> Prewarming returns to Compacting.
	require.NoError(t, s.importMeta.RemoveJob(ctx, holdJob.GetJobID()))
	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 20, CollectionID: task.CollectionId, PartitionID: 12,
		InsertChannel: task.SourceVchannel, SplitTargetVchannel: "",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 10,
	})))
	require.NoError(t, s.stepShardSplit(ctx, prewarming, true, false))
	compacting2, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, compacting2.GetState())

	// HashSplitCompaction replaces mixed segment 20 with pure 21 (T0) and 22 (T1) on S at dvPure2 > dvPure1.
	s.meta.Segments.DropSegment(20)
	for i, id := range []int64{21, 22} {
		require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: task.CollectionId, PartitionID: 12,
			InsertChannel: task.SourceVchannel, SplitTargetVchannel: task.TargetVchannels[i],
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 10,
		})))
	}
	_, nextView, commitSplit, abortSplit, _, err := s.meta.DataViewManager.BeginSplitViewUpdate(ctx, task.CollectionId)
	require.NoError(t, err)
	for _, sh := range nextView.GetShards() {
		if sh.GetVchannel() == task.SourceVchannel {
			sh.Partitions = []*viewpb.DataViewOfPartition{{
				PartitionId:                         12,
				SegmentIds:                          []int64{10, 21, 22},
				SegmentManifestVersions:             []int64{1, 1, 1},
				SegmentTransformStartAfterTimeticks: []uint64{10, 10, 10},
			}}
		}
	}
	require.NoError(t, s.meta.Catalog.Update(ctx, metastore.SaveDataView(nextView)))
	require.NoError(t, commitSplit())
	abortSplit()
	dvPure2 := qviews.FromProtoDataVersion(nextView.GetDataVersion())
	require.True(t, dvPure2.GT(dvPure1))

	// Stage 1 re-gates on S@dvPure2: stays in Compacting while sourceUp == dvPure1 < dvPure2.
	require.NoError(t, s.stepShardSplit(ctx, compacting2, true, false))
	stillCompacting, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, stillCompacting.GetState())

	// Once S catches up to dvPure2, advances to Prewarming -> Switching cleanly.
	views.sourceUp = dvPure2
	require.NoError(t, s.stepShardSplit(ctx, compacting2, true, false))
	prewarming2, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, prewarming2.GetState())

	require.NoError(t, s.stepShardSplit(ctx, prewarming2, true, false))
	switching, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSwitching, switching.GetState())

	// At Stage 3 cutover (TrySwitchShardSplitView), all pure segments [10, 21] / [22] project onto T0 / T1.
	changed, err := s.meta.TrySwitchShardSplitView(ctx, switching, 60, 65)
	require.NoError(t, err)
	require.True(t, changed)
	latestRef, err := s.meta.DataViewManager.Latest(ctx, task.CollectionId)
	require.NoError(t, err)
	for _, sh := range latestRef.DataView().GetShards() {
		switch sh.GetVchannel() {
		case task.TargetVchannels[0]:
			require.Equal(t, []int64{10, 21}, sh.GetPartitions()[0].GetSegmentIds())
		case task.TargetVchannels[1]:
			require.Equal(t, []int64{22}, sh.GetPartitions()[0].GetSegmentIds())
		}
	}
	latestRef.Deref()
}

func TestSplitGatesPKUpdateMaxShardNumHotShardAutoCapsAndDeferredClassification(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	c := s.meta.GetCollection(task.CollectionId)
	roleRPC := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RolePrimary, false, nil).Build()
	defer roleRPC.UnPatch()
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
	defer lock.UnPatch()

	// [H7.2] proxy.pkUpdate.enabled gates splitCollectionEligible & SplitShard (ErrParameterInvalid).
	splitConfig(t, &Params.ProxyCfg.PKUpdateEnabled, "true")
	require.False(t, splitCollectionEligible(c))
	_, err := s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	splitConfig(t, &Params.ProxyCfg.PKUpdateEnabled, "false")

	// [M6] proxy.maxShardNum gates splitCollectionEligible & SplitShard (ErrParameterInvalid).
	// c has 2 published read vchannels; splitting adds +1 -> 3 > MaxShardNum=2.
	splitConfig(t, &Params.ProxyCfg.MaxShardNum, "2")
	require.False(t, splitCollectionEligible(c))
	_, err = s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	splitConfig(t, &Params.ProxyCfg.MaxShardNum, "3")
	require.True(t, splitCollectionEligible(c))

	// [L1] hotShard picks the hottest over-threshold shard (max ratio), not first match.
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "100")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardSize, "1000")
	// First shard: 120 rows (1.2x), 500 bytes (0.5x) -> ratio 1.2
	// Second shard: 105 rows (1.05x), 2500 bytes (2.5x) -> ratio 2.5 (hottest!)
	s.meta.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: c.ID, PartitionID: 12, InsertChannel: c.VChannelNames[0],
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		NumOfRows: 120, Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 500}}}},
	}))
	s.meta.Segments.SetSegment(2, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2, CollectionID: c.ID, PartitionID: 12, InsertChannel: c.VChannelNames[1],
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		NumOfRows: 105, Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 2500}}}},
	}))
	require.Equal(t, c.VChannelNames[1], s.hotShard(ctx, c))

	// [L1] availableSplitDMLPChannels reflects DmlChannelNum - distinct used PChannels (and PreCreatedTopicEnabled).
	splitConfig(t, &Params.RootCoordCfg.DmlChannelNum, "3")
	require.Equal(t, 1, availableSplitDMLPChannels(c)) // 3 - len({"p0","p1"}) == 1 < 2
	splitConfig(t, &Params.CommonCfg.PreCreatedTopicEnabled, "true")
	splitConfig(t, &Params.CommonCfg.TopicNames, "p0,p1,p2,p3")
	require.Equal(t, 2, availableSplitDMLPChannels(c))
	splitConfig(t, &Params.CommonCfg.PreCreatedTopicEnabled, "false")

	// [L1] Auto-split scanner skips collections when DmlChannelNum has < 2 remaining PChannels
	// or when activeSplits >= maxConcurrentTasks, without spamming AdmissionDeferred metrics.
	nodeID := paramtable.GetStringNodeID()
	pchanDeferredBefore := testutil.ToFloat64(metrics.DataCoordShardSplitAdmissionDeferredTotal.WithLabelValues(nodeID, "pchannel_exhausted"))
	var splitCalls atomic.Int32
	allocPatch := mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).To(func(*snmanager.StreamingNodeManager, context.Context, balancer.AllocVChannelParam) ([]string, error) {
		splitCalls.Add(1)
		return task.TargetVchannels, nil
	}).Build()
	defer allocPatch.UnPatch()

	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "true")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitCheckInterval, "1")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxConcurrentTasks, "1")
	// Add 1 active split on another collection to hit maxConcurrentTasks=1, and also test DmlChannelNum=3 (<2 free).
	otherTask := &datapb.ShardSplitTaskInfo{TaskId: 777, CollectionId: 999, SourceVchannel: "p4_999v0", TargetVchannels: []string{"p5_999v1", "p6_999v2"}, State: datapb.ShardSplitTaskState_ShardSplitCompacting}
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, otherTask))
	loopCtx, cancelLoop := context.WithCancel(ctx)
	s.startShardSplitLoop(loopCtx)
	time.Sleep(1300 * time.Millisecond)
	require.Zero(t, splitCalls.Load())
	// Remove otherTask so maxConcurrentTasks allows 1, while DmlChannelNum=3 still leaves only 1 free PChannel (< 2).
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, 999))
	time.Sleep(1200 * time.Millisecond)
	cancelLoop()
	s.serverLoopWg.Wait()
	require.Zero(t, splitCalls.Load())
	require.Equal(t, pchanDeferredBefore, testutil.ToFloat64(metrics.DataCoordShardSplitAdmissionDeferredTotal.WithLabelValues(nodeID, "pchannel_exhausted")))

	// [L2] classifySplitDeferredReason ordering: standby compaction/hooks -> capability_missing, unauthenticated -> permission_denied.
	require.Equal(t, "capability_missing", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("standby s2 rejected split admission probe: standby s2 has compaction disabled for shard split")))
	require.Equal(t, "capability_missing", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("standby s2 shard split runtime hooks are not initialized")))
	require.Equal(t, "permission_denied", classifySplitDeferredReason(merr.Wrapf(merr.ErrPrivilegeNotAuthenticated, "standby s2 rejected probe")))
	require.Equal(t, "permission_denied", classifySplitDeferredReason(errors.New("standby s2 rpc error: code = Unauthenticated desc = token required")))
	require.Equal(t, "peer_unreachable", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("standby s2 is unreachable")))
}

func TestShardSplitLoopWaitPollIntervalAndImmediateWakeup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s, task, _, _ := splitFixture(t)
	origWait := splitWaitPollInterval
	splitWaitPollInterval = 400 * time.Millisecond
	t.Cleanup(func() { splitWaitPollInterval = origWait })

	roleRPC := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RoleSecondary, true, nil).Build()
	defer roleRPC.UnPatch()

	// Unloaded secondary in Prewarming returns err == nil while staying in Prewarming.
	prewarming := proto.CloneOf(task)
	prewarming.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, prewarming))

	var steps atomic.Int32
	var wakeInsideStep atomic.Bool
	var origStep func(*Server, context.Context, *datapb.ShardSplitTaskInfo, bool, bool) error
	stepPatch := mockey.Mock((*Server).stepShardSplit).Origin(&origStep).To(func(srv *Server, c context.Context, tsk *datapb.ShardSplitTaskInfo, p, r bool) error {
		if wakeInsideStep.CompareAndSwap(true, false) {
			srv.wakeSplitLoop()
		}
		steps.Add(1)
		return origStep(srv, c, tsk, p, r)
	}).Build()
	defer stepPatch.UnPatch()

	s.startShardSplitLoop(ctx)
	defer func() {
		cancel()
		s.serverLoopWg.Wait()
	}()

	// Initial tick runs once, then waits for splitWaitPollInterval (400ms) instead of spinning 20x/sec (50ms).
	require.Eventually(t, func() bool { return steps.Load() == 1 }, time.Second, 10*time.Millisecond)
	time.Sleep(180 * time.Millisecond)
	require.Equal(t, int32(1), steps.Load(), "must not spin at 50ms while waiting in same state")

	// wakeSplitLoop clears waitUntil immediately; if wakeSplitLoop also fires mid-step, it re-runs once more immediately.
	wakeInsideStep.Store(true)
	s.wakeSplitLoop()
	require.Eventually(t, func() bool { return steps.Load() >= 3 }, 200*time.Millisecond, 10*time.Millisecond)

	// Dropping the active split while waitUntil holds collID prunes waitUntil on the next wakeup.
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, prewarming.CollectionId))
	s.wakeSplitLoop()
	time.Sleep(30 * time.Millisecond)
}

func TestHashSplitSegmentChangeSourceStagingTimeoutExemption(t *testing.T) {
	ctx := t.Context()
	s, task, _, queue := splitFixture(t)
	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, compacting))

	// [M9.1] model.SegmentChangeSourceHashSplit invariants.
	require.Equal(t, "HashSplit", model.SegmentChangeSourceHashSplit.String())
	require.True(t, model.SegmentChangeSourceHashSplit.PreservesLogicalData())
	require.NoError(t, (&model.SegmentChangeGroup{GroupID: 1, CollectionID: 1, Source: model.SegmentChangeSourceHashSplit}).Validate())
	require.Error(t, (&model.SegmentChangeGroup{GroupID: 1, CollectionID: 1, Source: model.SegmentChangeSourceHashSplit, AwaitCommitFence: true}).Validate())

	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 601, CollectionID: task.CollectionId, PartitionID: 12,
		InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		IsSorted: true, NumOfRows: 20, TransformStartAfterTimetick: 10,
		Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 601, MemorySize: 1024}}}},
	})))
	var nextID int64 = 7000
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})
	done, err := s.compactMixedSourceSegments(ctx, compacting)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 1)

	mixTask := ctask.NewMixCompactionTask(queue.jobs[0], s.allocator, s.meta, nil, index.NewTestVersionManager())
	_ = mixTask.GetTaskResource()
	plan, err := mixTask.BuildCompactionRequest()
	require.NoError(t, err)
	require.Len(t, plan.GetSegmentBinlogs(), 1)

	// CompleteCompactionMutation stages HashSplitCompaction outputs under SegmentChangeSourceHashSplit.
	res := &datapb.CompactionPlanResult{
		PlanID: queue.jobs[0].GetPlanID(),
		State:  datapb.CompactionTaskState_completed,
		Type:   datapb.CompactionType_HashSplitCompaction,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:           queue.jobs[0].GetPreAllocatedSegmentIDs().GetBegin(),
			NumOfRows:           20,
			Channel:             task.SourceVchannel,
			SplitTargetVchannel: task.TargetVchannels[0],
			IsSorted:            true,
			InsertLogs:          []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9001, EntriesNum: 20, MemorySize: 1024}}}},
		}},
	}
	outputs, err := s.meta.CompleteCompactionMutation(ctx, queue.jobs[0], res)
	require.NoError(t, err)
	require.Len(t, outputs, 1)

	grp, err := s.meta.GetCompactionChangeGroup(queue.jobs[0])
	require.NoError(t, err)
	require.NotNil(t, grp)
	require.Equal(t, model.SegmentChangeSourceHashSplit, grp.Source)

	// [M9.1] Exempt SegmentChangeSourceHashSplit from stagingTimedOut while split is active,
	// and allow timeout once split is no longer active.
	splitConfig(t, &Params.DataCoordCfg.SegmentChangeStagingTimeout, "10")
	inspector := newSegmentChangeInspector(ctx, s.meta, s.allocator)
	aged := grp.Clone()
	aged.CreateTS = time.Now().Unix() - 3600
	require.False(t, inspector.stagingTimedOut(aged))
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, task.CollectionId))
	require.True(t, inspector.stagingTimedOut(aged))
}

func TestCreateSnapshotPostLockRoutingImportAckFilteringAndManifestRestoreGates(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	s.stateCode.Store(commonpb.StateCode_Healthy)
	c := s.meta.GetCollection(task.CollectionId)
	cWithDB := *c
	cWithDB.DatabaseName = "default"
	s.meta.AddCollection(&cWithDB)

	// 1. [L4] StartRestoreSnapshotLock must NOT reject RestoreSnapshot when source collection is in ShardSplitSwitching.
	switching := proto.CloneOf(task)
	switching.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, switching))
	startLockPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&noopBroadcastAPI{}, nil).Build()
	defer startLockPatch.UnPatch()

	restoreGuard, err := s.ddl.StartRestoreSnapshotLock(ctx, cWithDB.ID, "snap1", "default", "restored_coll")
	require.NoError(t, err)
	restoreGuard.Close()

	// 2. [L4] BatchUpdateManifest MUST reject during ShardSplitSwitching.
	seg := &datapb.SegmentInfo{
		ID:             710,
		CollectionID:   cWithDB.ID,
		PartitionID:    12,
		InsertChannel:  task.SourceVchannel,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
	}
	s.meta.Segments.SetSegment(710, meta.NewSegmentInfo(seg))
	status, err := s.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{
		CollectionId: cWithDB.ID,
		Items:        []*datapb.BatchUpdateManifestItem{{SegmentId: 710, ManifestVersion: 2}},
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
	// 2b. [NEW-L3.2] CreateSnapshot rejected by CheckShardSplitOperation returns ErrServiceNotReady
	// and sets recordDuration = false (does not observe DataCoordSnapshotCreateDuration).
	s.snapshotManager = snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil)
	snapGetPatch := mockey.Mock((*snapshot.Manager).GetSnapshot).Return(nil, merr.WrapErrSnapshotNotFound("s1", "not found")).Build()
	defer snapGetPatch.UnPatch()
	s.handler = &embeddedHandler{}
	preLockColl := cWithDB
	preLockColl.VChannelNames = []string{"p0_31v0", "p1_31v1"}
	handlerPatch := mockey.Mock((*embeddedHandler).GetCollection).Return(&preLockColl, nil).Build()
	defer handlerPatch.UnPatch()

	collLabel := strconv.FormatInt(cWithDB.ID, 10)
	metrics.DataCoordSnapshotCreateDuration.DeleteLabelValues(collLabel, metrics.FailLabel)
	metrics.DataCoordSnapshotCreateDuration.DeleteLabelValues(collLabel, metrics.SuccessLabel)
	beforeSeries := testutil.CollectAndCount(metrics.DataCoordSnapshotCreateDuration)
	rejResp, err := s.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{CollectionId: cWithDB.ID, Name: "s_blocked_by_split"})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(rejResp), merr.ErrServiceNotReady)
	require.Equal(t, beforeSeries, testutil.CollectAndCount(metrics.DataCoordSnapshotCreateDuration),
		"CheckShardSplitOperation rejection must not record DataCoordSnapshotCreateDuration")
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, cWithDB.ID))

	// 3. [H8] CreateSnapshot uses post-lock s.meta.GetCollection DDLChannels() (including split targets added before lock)
	// and rejects concurrent rename after lock acquisition.
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocID(mock.Anything).Return(int64(901), nil).Once()

	// Post-lock s.meta has prepared split targets p2_31v2, p3_31v3!
	pair := [2]string{task.TargetVchannels[0], task.TargetVchannels[1]}
	vcs, pcs, infos, mod, _, err := routing.ApplyPrepare(cWithDB.VChannelNames, cWithDB.PChannelNames, cWithDB.ShardInfos, cWithDB.ShardModulus, task.SourceVchannel, pair)
	require.NoError(t, err)
	postLockColl := cWithDB
	postLockColl.VChannelNames = vcs
	postLockColl.PChannelNames = pcs
	postLockColl.ShardInfos = infos
	postLockColl.ShardModulus = mod
	s.meta.AddCollection(&postLockColl)

	var broadcastChannels []string
	startLockPatch.UnPatch()
	captureLockPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		return splitBroadcastFunc(func(_ context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
			broadcastChannels = slices.Clone(msg.BroadcastHeader().VChannels)
			return &streamtypes.BroadcastAppendResult{}, nil
		}), nil
	}).Build()
	defer captureLockPatch.UnPatch()

	snapResp, err := s.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{CollectionId: cWithDB.ID, Name: "s1"})
	require.NoError(t, err)
	require.NoError(t, merr.Error(snapResp))
	for _, wantCh := range postLockColl.DDLChannels() {
		require.Contains(t, broadcastChannels, wantCh)
	}

	// Simulate concurrent rename before lock acquisition: post-lock Schema.Name differs from pre-lock name.
	renamedColl := postLockColl
	renamedColl.Schema = proto.CloneOf(postLockColl.Schema)
	renamedColl.Schema.Name = "renamed_after_prelock"
	s.meta.AddCollection(&renamedColl)
	snapResp, err = s.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{CollectionId: cWithDB.ID, Name: "s2"})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(snapResp), merr.ErrServiceNotReady)

	// 4. [M6] createImportJobFromAck filters legacy nil-ShardRouting VChannelNames by result.Results
	// in deterministic order without mutating the shared CollectionInfo slice!
	sharedBacking := []string{"p0_31v0", "p1_31v1", "p2_31v2", "p3_31v3"}
	sharedColl := &meta.CollectionInfo{
		ID:            cWithDB.ID,
		State:         etcdpb.CollectionState_CollectionCreated,
		DatabaseName:  "default",
		Schema:        &schemapb.CollectionSchema{Name: "imp_coll"},
		VChannelNames: sharedBacking,
	}
	handlerPatch.UnPatch()
	impHandlerPatch := mockey.Mock((*embeddedHandler).GetCollection).Return(sharedColl, nil).Build()
	defer impHandlerPatch.UnPatch()
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(int64(2)).Return(int64(500), int64(502), nil).Once()

	ctrl := funcutil.GetControlChannel("p0")
	impRaw := message.NewImportMessageBuilderV1().
		WithHeader(&message.ImportMessageHeader{}).
		WithBody(&msgpb.ImportMsg{
			JobID:          888,
			CollectionID:   cWithDB.ID,
			CollectionName: "imp_coll",
			DbName:         "default",
			Schema:         &schemapb.CollectionSchema{Name: "imp_coll"},
			Files:          []*msgpb.ImportFile{{Id: 1, Paths: []string{"files/a.parquet"}}},
		}).
		WithBroadcast([]string{"p0_31v0", "p1_31v1", ctrl}).
		MustBuildBroadcast()
	impResp, err := s.createImportJobFromAck(ctx, message.BroadcastResultImportMessageV1{
		Message: message.MustAsBroadcastImportMessageV1(impRaw),
		Results: map[string]*message.AppendResult{
			"p1_31v1": {TimeTick: 100},
			"p0_31v0": {TimeTick: 100},
			ctrl:      {TimeTick: 100},
		},
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(impResp.GetStatus()))
	createdJob := s.importMeta.GetJob(ctx, 888)
	require.NotNil(t, createdJob)
	// Preserves deterministic collection order ["p0_31v0", "p1_31v1"] while excluding post-broadcast ["p2_31v2", "p3_31v3"],
	// and leaves sharedBacking completely untouched!
	require.Equal(t, []string{"p0_31v0", "p1_31v1"}, createdJob.GetVchannels())
	require.Equal(t, []string{"p0_31v0", "p1_31v1", "p2_31v2", "p3_31v3"}, sharedBacking)
}

func TestBroadcastDataViewRefreshAndSnapshotFromDataViewsPostSplit(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	s.stateCode.Store(commonpb.StateCode_Healthy)
	handler := newServerHandler(s)
	s.handler = handler

	// While a shard split is active (e.g., secondary still draining), BARRIER DataView pin waits.
	draining := proto.CloneOf(task)
	draining.State = datapb.ShardSplitTaskState_ShardSplitDraining
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, draining))

	source := s.BroadcastDataViews()
	_, err := source.Refresh(ctx, task.CollectionId)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// Once split finishes and source S is retired, BARRIER DataView pin succeeds and
	// GenSnapshotFromDataViews uses PublishedReadVChannels() + populates ShardRouting.
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, task.CollectionId))
	c := s.meta.GetCollection(task.CollectionId)
	pair := [2]string{task.TargetVchannels[0], task.TargetVchannels[1]}
	vcs, pcs, infos, mod, _, err := routing.ApplyPrepare(c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus, task.SourceVchannel, pair)
	require.NoError(t, err)
	infos, _, err = routing.ApplySwitch(vcs, infos, mod, task.SourceVchannel, pair)
	require.NoError(t, err)
	infos[0].State = etcdpb.ShardState_ShardRetired
	retiredColl := *c
	retiredColl.VChannelNames = vcs
	retiredColl.PChannelNames = pcs
	retiredColl.ShardInfos = infos
	retiredColl.ShardModulus = mod
	retiredColl.ShardsNum = int32(len(retiredColl.PublishedReadVChannels()))
	s.meta.AddCollection(&retiredColl)

	_, next, commit, abort, _, err := s.dataViewManager.BeginSplitViewUpdate(ctx, task.CollectionId)
	require.NoError(t, err)
	next.Shards = nil
	for _, vc := range retiredColl.PublishedReadVChannels() {
		next.Shards = append(next.Shards, &viewpb.DataViewOfShard{
			Vchannel:                             vc,
			GrowingTransformStartAfterTimetick:   100,
			CompactedTransformStartAfterTimetick: 100,
		})
	}
	require.NoError(t, commit())
	abort()

	ref, err := source.Refresh(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()

	live := retiredColl.PublishedReadVChannels()
	require.Len(t, live, 3)
	require.Len(t, retiredColl.VChannelNames, 4, "retired source remains in VChannelNames as tombstone")
	positions := make([]*msgpb.MsgPosition, 0, len(live))
	acks := make(map[string]*message.AppendResult, len(live))
	for _, vc := range live {
		positions = append(positions, &msgpb.MsgPosition{ChannelName: vc, Timestamp: 120})
		acks[vc] = &message.AppendResult{TimeTick: 120, DataView: ref.DataView}
	}
	snapData, err := handler.GenSnapshotFromDataViews(ctx, task.CollectionId, positions, acks)
	require.NoError(t, err)
	require.Equal(t, live, snapData.Collection.GetVirtualChannelNames())
	require.EqualValues(t, 3, snapData.Collection.GetNumShards())
	require.NotNil(t, snapData.Collection.GetShardRouting())
	require.EqualValues(t, retiredColl.ShardModulus, snapData.Collection.GetShardRouting().GetShardModulus())
	require.Len(t, snapData.Collection.GetShardRouting().GetShards(), 3)
}
