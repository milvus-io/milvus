package message_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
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
			TaskId:                17,
			CollectionId:          12,
			SourceVchannel:        "s0",
			TargetVchannels:       []string{"t1", "t2"},
			TargetPchannels:       []string{"p1", "p2"},
			NewShardModulus:       4,
			TargetResidues:        map[string]*datapb.Uint32List{"t1": {Values: []uint32{0}}, "t2": {Values: []uint32{2}}},
			State:                 datapb.ShardSplitTaskState_ShardSplitDraining,
			PrepareTimeTick:       50,
			SwitchTimeTick:        100,
			TargetSwitchTimeTick:  120,
			TargetDataviewVersion: &viewpb.DataVersion{CompactVersion: 8},
		},
		&datapb.CompactionPlan{
			PlanID: 42,
			Type:   datapb.CompactionType_HashSplitCompaction,
			SplitRouting: &datapb.HashSplitRouting{
				TaskId:          17,
				SourceVchannel:  "s0",
				NewShardModulus: 4,
				TargetVchannels: []string{"t1", "t2"},
				TargetResidues:  map[string]*datapb.Uint32List{"t1": {Values: []uint32{0}}, "t2": {Values: []uint32{2}}},
			},
		},
		&streamingpb.VChannelMeta{
			Vchannel:             "t1",
			SplitGenesisTimeTick: 120,
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     29,
				State:           etcdpb.ShardState_ShardSplitSourcePreparing,
				SourceVchannel:  "t1",
				TargetVchannels: []string{"t3", "t4"},
				PrepareTimeTick: 240,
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
