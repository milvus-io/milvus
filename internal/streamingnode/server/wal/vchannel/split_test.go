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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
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
	observe(message.NewCreateCollectionMessageBuilderV1().WithVChannel(src).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1, PartitionIds: []int64{1}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionID: 1, CollectionSchema: schema}).
		MustBuildMutable().WithLastConfirmed(id10).WithTimeTick(10).IntoImmutableMessage(id10))

	id20 := walimplstest.NewTestMessageID(20)
	prepSrc := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: src, TargetVchannels: []string{target, other}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id20).WithTimeTick(20).IntoImmutableMessage(id20)
	observe(prepSrc)

	srcState := manager.RecoverySnapshot().VChannels[src]
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, srcState.State)
	require.EqualValues(t, 20, srcState.CheckpointTimeTick)
	require.EqualValues(t, 20, srcState.Split.GetPrepareTimeTick())
	require.False(t, manager.Module(src).IsPreparingSplitTarget())
	require.True(t, manager.Module(src).vchannelView.IsActive())
	require.True(t, manager.Module(src).vchannelView.RetainsSplitTargetSegments())

	// Target creation via PrepareShardSplit installs SPLIT_TARGET_PREPARING.
	prepTgt := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(target).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: src, TargetVchannels: []string{target, other}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id20).WithTimeTick(20).IntoImmutableMessage(id20)
	observe(prepTgt)

	got := manager.RecoverySnapshot().VChannels[target]
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, got.State)
	require.Equal(t, "c", got.Schema.Name)
	require.True(t, manager.Module(target).IsPreparingSplitTarget())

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
	require.True(t, recovered.Module(target).IsPreparingSplitTarget())

	// buildReplicaView handles PrepareShardSplit on target genesis and source replay without panicking.
	qvMeta := &viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     target,
		Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
	}
	walView, err := buildReplicaView(t.Context(), qvMeta, nil, nil, []message.ImmutableMessage{prepTgt}, 20)
	require.NoError(t, err)
	require.Equal(t, target, walView.VChannel)
	require.Equal(t, "c", walView.Schema.GetName())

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

	// Invalid split transition logs error without panicking or mutating state.
	view := NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
		Vchannel:           src,
		State:              streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		CheckpointTimeTick: 20,
		CollectionInfo:     &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
		Split:              &streamingpb.VChannelSplitState{SplitTaskId: 2, SourceVchannel: src, TargetVchannels: []string{target, other}},
	})
	id40 := walimplstest.NewTestMessageID(40)
	otherPrep := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 99, SourceVchannel: src, TargetVchannels: []string{target, other}}).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id40).WithTimeTick(40).IntoImmutableMessage(id40)
	view.observeSplit(otherPrep, splitstate.Immutable(otherPrep))
	require.EqualValues(t, 2, view.AssignmentMeta().GetSplit().GetSplitTaskId())
}
