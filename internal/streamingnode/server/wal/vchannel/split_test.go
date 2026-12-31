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

package vchannel

import (
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type splitEvents chan wal.TransformLogStreamEvent

func (h splitEvents) Handle(event wal.TransformLogStreamEvent) { h <- event }
func (splitEvents) Close()                                     {}

func TestPreparedTargetAndSourceRecovery(t *testing.T) {
	const (
		src    = "p_1v0"
		target = "p_1v4"
		other  = "q_1v5"
	)
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", SummaryManager: summary})
	require.NoError(t, err)
	defer manager.Close()

	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	observe := func(raw message.ImmutableMessage) {
		summary.ObserveMessage(t.Context(), raw)
		owner := tracker.Track(raw)
		ref := owner.Clone()
		manager.ObserveMessage(t.Context(), ref)
		ref.Release()
		owner.Release()
	}

	schema := &schemapb.CollectionSchema{Name: "c"}
	// Create source shard then observe PrepareShardSplit on both source and target.
	id10 := walimplstest.NewTestMessageID(10)
	createSrc := message.NewCreateCollectionMessageBuilderV1().WithVChannel(src).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1, PartitionIds: []int64{1}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionID: 1, CollectionSchema: schema}).
		MustBuildMutable().WithLastConfirmed(id10).WithTimeTick(10).IntoImmutableMessage(id10)
	observe(createSrc)

	prepHeader := func(taskID int64) *message.PrepareShardSplitMessageHeader {
		return &message.PrepareShardSplitMessageHeader{
			CollectionId:         1,
			SplitTaskId:          taskID,
			SourceVchannel:       src,
			TargetVchannels:      []string{target, other},
			ShardModulus:         2,
			FirstTargetResidues:  []uint32{0},
			SecondTargetResidues: []uint32{1},
		}
	}
	id20 := walimplstest.NewTestMessageID(20)
	prepSrc := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(src).
		WithHeader(prepHeader(2)).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id20).WithTimeTick(20).IntoImmutableMessage(id20)
	observe(prepSrc)

	srcState := manager.RecoverySnapshot().VChannels[src]
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, srcState.State)
	require.EqualValues(t, 2, srcState.Split.GetSplitTaskId())
	require.EqualValues(t, 2, srcState.Split.GetShardModulus())
	require.True(t, manager.Module(src).vchannelView.IsActive())

	// GetSchemaVersion succeeds on a SPLIT_SOURCE_PREPARING source serving live reads.
	srcSchema, err := manager.Module(src).GetSchemaVersion(1, 0)
	require.NoError(t, err)
	require.Equal(t, "c", srcSchema.GetSchema().GetName())

	// Fenced and splitted VChannelView states return ShardFenced so Proxy fails over / refreshes routing.
	for _, fencedState := range []streamingpb.VChannelState{
		streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
	} {
		fencedView := NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
			Vchannel:       src,
			State:          fencedState,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
		})
		_, fencedErr := fencedView.GetSchemaVersion(1, 0)
		require.True(t, status.AsStreamingError(fencedErr).IsShardFenced(), fencedState.String())
	}

	// Target creation via PrepareShardSplit installs SPLIT_TARGET_PREPARING.
	prepTgt := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(target).
		WithHeader(prepHeader(2)).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id20).WithTimeTick(20).IntoImmutableMessage(id20)
	observe(prepTgt)

	got := manager.RecoverySnapshot().VChannels[target]
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, got.State)
	require.Equal(t, "c", got.Schema.Name)

	// GetSchemaVersion also succeeds on a SPLIT_TARGET_PREPARING vchannel.
	tgtSchema, err := manager.Module(target).GetSchemaVersion(1, 0)
	require.NoError(t, err)
	require.Equal(t, "c", tgtSchema.GetSchema().GetName())

	// CreatePartition and TruncateCollection remain observable on open preparing vchannels.
	id25 := walimplstest.NewTestMessageID(25)
	observe(message.NewCreatePartitionMessageBuilderV1().WithVChannel(target).
		WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 1, PartitionId: 2}).
		WithBody(&msgpb.CreatePartitionRequest{CollectionID: 1}).
		MustBuildMutable().WithLastConfirmed(id25).WithTimeTick(25).IntoImmutableMessage(id25))
	require.Contains(t, manager.RecoverySnapshot().VChannels[target].PartitionIDs, int64(2))

	recovered, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel:      "p",
		VChannelMetas: map[string]*streamingpb.VChannelMeta{target: manager.Module(target).vchannelView.AssignmentMeta()},
	})
	require.NoError(t, err)
	defer recovered.Close()
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, recovered.RecoverySnapshot().VChannels[target].State)

	// buildReplicaView handles PrepareShardSplit on both target genesis and preparing source replay.
	tgtQVMeta := &viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     target,
		Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
	}
	walView, err := buildReplicaView(t.Context(), tgtQVMeta, nil, nil, []message.ImmutableMessage{prepTgt}, 20)
	require.NoError(t, err)
	require.Equal(t, target, walView.VChannel)
	require.Equal(t, "c", walView.Schema.GetName())

	srcQVMeta := &viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     src,
		Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
	}
	srcWalView, err := buildReplicaView(t.Context(), srcQVMeta, nil, nil, []message.ImmutableMessage{createSrc, prepSrc}, 20)
	require.NoError(t, err)
	require.Equal(t, src, srcWalView.VChannel)
	require.Equal(t, "c", srcWalView.Schema.GetName())

	// Segment created with _st preserves SplitTargetVchannel and is retained on preparing source.
	id30 := walimplstest.NewTestMessageID(30)
	createSeg := message.MustAsImmutableCreateSegmentMessageV2(
		message.NewCreateSegmentMessageBuilderV2().WithVChannel(src).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: target}).
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 1, SegmentId: 500}).
			WithBody(&message.CreateSegmentMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id30).WithTimeTick(30).IntoImmutableMessage(id30),
	)
	segView := segment.NewSegmentViewFromCreateSegmentMessageWithConfig(createSeg, schema, segment.ViewConfig{})
	require.True(t, segView.HasSplitTarget())
	wpSeg, ok := segView.WritePathRecoveryState()
	require.True(t, ok)
	require.Equal(t, target, wpSeg.SplitTargetVchannel)

	// Attach growing segment to preparing source, then send:
	// 1) a duplicate PrepareShardSplit with the same task ID at a later tick, and
	// 2) an invalid conflicting PrepareShardSplit with a different task ID.
	// In both cases observeSplit returns false and module must NOT flush existing segments.
	srcMod := manager.Module(src)
	srcMod.mu.Lock()
	srcMod.segments[500] = segView
	srcMod.mu.Unlock()
	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, segView.AssignmentMeta().GetState())

	id35 := walimplstest.NewTestMessageID(35)
	dupPrep := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(src).
		WithHeader(prepHeader(2)).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id35).WithTimeTick(35).IntoImmutableMessage(id35)
	observe(dupPrep)
	require.EqualValues(t, 20, manager.Module(src).vchannelView.AssignmentMeta().GetCheckpointTimeTick())
	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, segView.AssignmentMeta().GetState())

	id40 := walimplstest.NewTestMessageID(40)
	otherPrep := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(src).
		WithHeader(prepHeader(99)).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id40).WithTimeTick(40).IntoImmutableMessage(id40)
	observe(otherPrep)
	require.EqualValues(t, 2, manager.Module(src).vchannelView.AssignmentMeta().GetSplit().GetSplitTaskId())
	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, segView.AssignmentMeta().GetState())

	// TransformLog subscription syncs on prepared target.
	stream, err := manager.AcquireStream(t.Context(), "p")
	require.NoError(t, err)
	defer stream.Close()
	h := make(splitEvents, 10)
	sub, err := stream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: target, StartAfterTimeTick: 20, Handler: h})
	require.NoError(t, err)
	defer sub.Close()
	select {
	case event := <-h:
		require.NotNil(t, event.SyncUp)
		require.GreaterOrEqual(t, event.SyncUp.TimeTick, uint64(20))
	case <-time.After(time.Second):
		t.Fatal("prepared target subscription did not sync")
	}

	// Out-of-order and invalid observeSplit calls return false without mutating state.
	view := NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
		Vchannel:           src,
		State:              streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		CheckpointTimeTick: 20,
		CollectionInfo:     &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
		Split:              &streamingpb.VChannelSplitState{SplitTaskId: 2, SourceVchannel: src, TargetVchannels: []string{target, other}},
	})
	require.False(t, view.observeSplit(t.Context(), otherPrep, splitstate.PrepareFromImmutable(otherPrep)))
	require.EqualValues(t, 2, view.AssignmentMeta().GetSplit().GetSplitTaskId())

	id15 := walimplstest.NewTestMessageID(15)
	stalePrep := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(src).
		WithHeader(prepHeader(2)).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id15).WithTimeTick(15).IntoImmutableMessage(id15)
	require.False(t, view.observeSplit(t.Context(), stalePrep, splitstate.PrepareFromImmutable(stalePrep)))
	require.False(t, view.IsSplitSourceForTask(target, splitstate.PrepareFromImmutable(prepSrc)))
	require.True(t, view.IsSplitSourceForTask(src, splitstate.PrepareFromImmutable(prepSrc)))

	// Crash-replay regression: when VChannelMeta already persisted SPLIT_SOURCE_PREPARING
	// at CheckpointTimeTick=20 while a pre-split mixed segment (created at 15, no _st)
	// recovered as GROWING (closingTimeTick==0), replaying PrepareShardSplit at tick 20
	// must reconstruct the segment close/flush while leaving post-split _st segments open.
	preSplitCreate := message.MustAsImmutableCreateSegmentMessageV2(
		message.NewCreateSegmentMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 1, SegmentId: 100}).
			WithBody(&message.CreateSegmentMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id15).WithTimeTick(15).IntoImmutableMessage(id15),
	)
	preSplitMeta := segment.NewSegmentAssignmentMetaFromCreateSegmentMessage(preSplitCreate)
	postSplitMeta := segView.AssignmentMeta()
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	submitted := make(chan nodescheduler.Task, 4)
	submitPatch := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		submitted <- task
		return nil
	}).Build()
	defer submitPatch.UnPatch()

	crashManager, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel:      "p",
		VChannelMetas: map[string]*streamingpb.VChannelMeta{src: manager.Module(src).vchannelView.AssignmentMeta()},
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{
			100: preSplitMeta,
			500: postSplitMeta,
		},
		Runtime: moduleapi.Runtime{Scheduler: scheduler},
	})
	require.NoError(t, err)
	defer crashManager.Close()

	// Before replay, both recovered GROWING segments report open on the write path.
	_, openBefore := crashManager.Module(src).segments[100].WritePathRecoveryState()
	require.True(t, openBefore)
	require.Empty(t, submitted)

	owner20 := tracker.Track(prepSrc)
	ref20 := owner20.Clone()
	crashManager.ObserveMessage(t.Context(), ref20)
	ref20.Release()
	owner20.Release()

	// Pre-split mixed segment 100 is now closed (flushing), schedules its L1 commit task,
	// and is excluded from write-path recovery, whereas post-split _st segment 500 stays open.
	require.Len(t, submitted, 1)
	_, openPreAfter := crashManager.Module(src).segments[100].WritePathRecoveryState()
	require.False(t, openPreAfter)
	_, openPostAfter := crashManager.Module(src).segments[500].WritePathRecoveryState()
	require.True(t, openPostAfter)
}
