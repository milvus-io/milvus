package message_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestSplitTargetEnvelopeProperty(t *testing.T) {
	require.Nil(t, message.SplitTargetOf(nil))
	require.Nil(t, message.OverwriteSplitTarget(nil, &message.SplitTarget{Ordinal: 0, Vchannel: "target-a"}))

	for _, target := range []*message.SplitTarget{
		nil,
		{Ordinal: 0, Vchannel: "target-a"},
		{Ordinal: 1, Vchannel: "target-b"},
	} {
		msgs := []message.MutableMessage{
			message.NewInsertMessageBuilderV1().WithHeader(&message.InsertMessageHeader{CollectionId: 1}).
				WithBody(&msgpb.InsertRequest{}).WithVChannel("source").WithSplitTarget(target).MustBuildMutable(),
			message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1}).
				WithBody(&message.InsertMessageBody{}).WithVChannel("source").WithSplitTarget(target).MustBuildMutable(),
			message.NewUpsertMessageBuilderV2().WithHeader(&message.UpsertMessageHeader{CollectionId: 1}).
				WithBody(&message.UpsertMessageBody{}).WithVChannel("source").WithSplitTarget(target).MustBuildMutable(),
			message.NewDeleteMessageBuilderV1().WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).
				WithBody(&msgpb.DeleteRequest{}).WithVChannel("source").WithSplitTarget(target).MustBuildMutable(),
			message.NewCreateSegmentMessageBuilderV2().WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1}).
				WithBody(&message.CreateSegmentMessageBody{}).WithVChannel("source").WithSplitTarget(target).MustBuildMutable(),
			message.NewFlushMessageBuilderV2().WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 2, SegmentId: 3}).
				WithBody(&message.FlushMessageBody{}).WithVChannel("source").WithSplitTarget(target).MustBuildMutable(),
		}
		for _, msg := range msgs {
			require.Equal(t, "source", msg.VChannel())
			got := message.SplitTargetOf(msg)
			if target == nil {
				require.Nil(t, got)
			} else {
				require.True(t, proto.Equal(target, got))
			}

			// Verify _st survives immutable conversion and CDC replication, and can be remapped in place.
			id := walimplstest.NewTestMessageID(1)
			immutable := msg.WithTimeTick(10).WithLastConfirmed(id).IntoImmutableMessage(id)
			if target == nil {
				require.Nil(t, message.SplitTargetOf(immutable))
			} else {
				require.True(t, proto.Equal(target, message.SplitTargetOf(immutable)))
			}
			replica := message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("", immutable))
			if target == nil {
				require.Nil(t, message.SplitTargetOf(replica))
			} else {
				require.True(t, proto.Equal(target, message.SplitTargetOf(replica)))
				remapped := &message.SplitTarget{Ordinal: target.Ordinal, Vchannel: "standby-" + target.Vchannel}
				message.OverwriteSplitTarget(replica, remapped)
				require.True(t, proto.Equal(remapped, message.SplitTargetOf(replica)))
				message.OverwriteSplitTarget(replica, nil)
				require.Nil(t, message.SplitTargetOf(replica))
			}
		}
	}
}

func TestSplitControlMessageSemantics(t *testing.T) {
	for _, typ := range []message.MessageType{
		message.MessageTypePrepareShardSplit,
		message.MessageTypeSwitchShardSplit,
		message.MessageTypeRetireSplitSource,
	} {
		require.True(t, typ.Valid())
		require.True(t, typ.IsExclusiveRequired())
		require.False(t, typ.IsSelfControlled())
	}

	source := "source"
	channels := []string{source, "target-a", "target-b"}
	activate := message.NewSwitchShardSplitMessageBuilderV2().WithHeader(&message.SwitchShardSplitMessageHeader{
		CollectionId: 5, SplitTaskId: 7, SourceVchannel: source, TargetVchannels: channels[1:],
	}).WithBody(&message.SwitchShardSplitMessageBody{}).WithBroadcast(channels).MustBuildBroadcast()
	copies := activate.WithBroadcastID(9).SplitIntoMutableMessage()
	require.Len(t, copies, 3)
	for _, copy := range copies {
		require.False(t, copy.IsUnreplicable())
		require.Zero(t, copy.BarrierTimeTick())

		copy.WithBarrierTimeTick(40)
		require.Equal(t, uint64(40), copy.BarrierTimeTick())
		id := walimplstest.NewTestMessageID(1)
		immutable := copy.WithTimeTick(41).WithLastConfirmed(id).IntoImmutableMessage(id)
		replica := message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("", immutable))
		// Primary-cluster _btt must be stripped across replication.
		require.Zero(t, replica.BarrierTimeTick())
		replica.WithBarrierTimeTick(18)
		require.Equal(t, uint64(18), replica.BarrierTimeTick())
	}

	retire := message.NewRetireSplitSourceMessageBuilderV2().WithHeader(&message.RetireSplitSourceMessageHeader{
		CollectionId: 5, SplitTaskId: 7, SourceVchannel: source,
	}).WithBody(&message.RetireSplitSourceMessageBody{}).WithVChannel(source).MustBuildMutable()
	require.True(t, retire.IsUnreplicable())
}

func TestOverwriteBarrierTimeTick(t *testing.T) {
	msg := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel("target-a").
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    5,
			SplitTaskId:     7,
			SourceVchannel:  "source",
			TargetVchannels: []string{"target-a", "target-b"},
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable()

	require.Zero(t, msg.BarrierTimeTick())
	require.Same(t, msg, msg.OverwriteBarrierTimeTick(40))
	require.EqualValues(t, 40, msg.BarrierTimeTick())

	// Overwriting an already-populated _btt must succeed without panicking.
	require.Same(t, msg, msg.OverwriteBarrierTimeTick(95))
	require.EqualValues(t, 95, msg.BarrierTimeTick())
	require.Same(t, msg, msg.OverwriteBarrierTimeTick(60))
	require.EqualValues(t, 60, msg.BarrierTimeTick())

	require.Panics(t, func() {
		msg.OverwriteBarrierTimeTick(0)
	})
}

func TestSplitProtoRoundTrips(t *testing.T) {
	for _, msg := range []proto.Message{
		&message.SplitTarget{Ordinal: 0, Vchannel: "t1"},
		&viewpb.DataViewOfShard{
			Vchannel: "t1",
			SplitSource: &viewpb.SplitSource{
				ParentVchannel:            "s0",
				GrowingStartAfterTimetick: 88,
				SwitchTimetick:            100,
			},
		},
		&viewpb.QueryViewMeta{
			CollectionId: 12,
			Vchannel:     "t1",
			SplitSource: &viewpb.SplitSource{
				ParentVchannel:            "s0",
				GrowingStartAfterTimetick: 88,
				SwitchTimetick:            100,
			},
		},
		&datapb.ShardSplitTaskInfo{
			TaskId:          17,
			CollectionId:    12,
			SourceVchannel:  "s0",
			TargetVchannels: []string{"t1", "t2"},
			State:           datapb.ShardSplitTaskState_ShardSplitDraining,
			SwitchTimeTick:  100,
		},
		&datapb.CompactionPlan{
			PlanID: 42,
			Type:   datapb.CompactionType_HashSplitCompaction,
			SplitRouting: &datapb.HashSplitRouting{
				TaskId:          17,
				SourceVchannel:  "s0",
				NewShardModulus: 4,
				Targets: []*datapb.ShardResidues{
					{Vchannel: "t1", Residues: []uint32{0}},
					{Vchannel: "t2", Residues: []uint32{2}},
				},
			},
		},
		&streamingpb.VChannelMeta{
			Vchannel: "t1",
			State:    streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     29,
				SourceVchannel:  "t1",
				TargetVchannels: []string{"t3", "t4"},
				SwitchTimeTick:  260,
			},
		},
	} {
		raw, err := proto.Marshal(msg)
		require.NoError(t, err)
		decoded := msg.ProtoReflect().New().Interface()
		require.NoError(t, proto.Unmarshal(raw, decoded))
		require.True(t, proto.Equal(msg, decoded))
	}
}
